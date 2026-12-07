package mail

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	stdmail "net/mail"
	"net/smtp"
	"time"

	"memoryplanet/platform/jobs"
	security "memoryplanet/platform/securetoken"
)

type Config struct {
	Outbox                                     security.Keyring
	MailFrom, SMTPAddr, SMTPUser, SMTPPassword string
	RequireTLS                                 bool
}

func Handler(c Config) jobs.Handler {
	return func(ctx context.Context, job jobs.Job) error {
		var metadata struct {
			ExpiresAt time.Time `json:"expires_at"`
		}
		if err := json.Unmarshal(job.Payload, &metadata); err != nil {
			return jobs.PermanentError{Code: "invalid_job_payload"}
		}
		if time.Now().After(metadata.ExpiresAt) {
			return jobs.PermanentError{Code: "email_token_expired"}
		}
		plain, err := c.Outbox.Open(job.SensitiveKeyID, job.SensitivePayload, "memory-planet/mail/v1")
		if err != nil {
			return fmt.Errorf("decrypt email: %w", err)
		}
		var payload struct{ To, Subject, Body string }
		if err = json.Unmarshal(plain, &payload); err != nil {
			return jobs.PermanentError{Code: "invalid_email_payload"}
		}
		to, err := stdmail.ParseAddress(payload.To)
		if err != nil {
			return jobs.PermanentError{Code: "invalid_email_recipient"}
		}
		from, err := stdmail.ParseAddress(c.MailFrom)
		if err != nil {
			return jobs.PermanentError{Code: "invalid_mail_configuration"}
		}
		host, _, err := net.SplitHostPort(c.SMTPAddr)
		if err != nil {
			return err
		}
		dialer := net.Dialer{Timeout: 5 * time.Second}
		conn, err := dialer.DialContext(ctx, "tcp", c.SMTPAddr)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err = conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		client, err := smtp.NewClient(conn, host)
		if err != nil {
			return err
		}
		defer client.Close()
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err = client.StartTLS(
				&tls.Config{ServerName: host, MinVersion: tls.VersionTLS12},
			); err != nil {
				return err
			}
		} else if c.RequireTLS {
			return fmt.Errorf("SMTP server lacks STARTTLS")
		}
		if c.SMTPUser != "" {
			if err = client.Auth(smtp.PlainAuth("", c.SMTPUser, c.SMTPPassword, host)); err != nil {
				return err
			}
		}
		if err = client.Mail(from.Address); err != nil {
			return err
		}
		if err = client.Rcpt(to.Address); err != nil {
			return err
		}
		var message bytes.Buffer
		fmt.Fprintf(
			&message,
			"From: %s\r\nTo: %s\r\nSubject: %s\r\nDate: %s\r\nMIME-Version: 1.0\r\n"+
				"Content-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n",
			from.String(),
			to.String(),
			mime.QEncoding.Encode("UTF-8", payload.Subject),
			time.Now().Format(time.RFC1123Z),
		)
		writer := quotedprintable.NewWriter(&message)
		if _, err = writer.Write([]byte(payload.Body)); err != nil {
			return err
		}
		if err = writer.Close(); err != nil {
			return err
		}
		out, err := client.Data()
		if err != nil {
			return err
		}
		if _, err = out.Write(message.Bytes()); err != nil {
			out.Close()
			return err
		}
		if err = out.Close(); err != nil {
			return err
		}
		return client.Quit()
	}
}
