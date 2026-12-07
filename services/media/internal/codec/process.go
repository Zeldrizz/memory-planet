package codec

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	media "memoryplanet/media/internal/processing"
	"memoryplanet/platform/jobs"
)

const Recipe = "vips-webp-srgb-1920-480_ffmpeg-safe-remux-h264-720-aac-opus-economy-v5"

func (s Sandbox) Recipe() string { return Recipe }
func (s Sandbox) Convert(ctx context.Context, input, output, kind string) (media.ProcessingResult, error) {
	r, e := s.Process(ctx, input, output, kind)
	return media.ProcessingResult{Variants: r.Variants, Metadata: r.Metadata, Mime: r.Mime}, e
}

type Result struct {
	Variants []media.Variant
	Metadata map[string]any
	Mime     string
}

func (s Sandbox) Process(ctx context.Context, input, output, kind string) (Result, error) {
	result := Result{
		Variants: []media.Variant{},
		Metadata: map[string]any{},
		Mime:     "application/octet-stream",
	}
	if kind == "ATTACHMENT" {
		return result, nil
	}
	if kind == "IMAGE" {
		return s.image(ctx, input, output)
	}
	return s.av(ctx, input, output, kind)
}

func (s Sandbox) image(ctx context.Context, input, output string) (Result, error) {
	result := Result{Metadata: map[string]any{}, Mime: "image/*"}
	header, e := s.run(ctx, input, output, "vipsheader", "-a", "/input")
	if e != nil {
		return result, jobs.PermanentError{Code: "unsupported_or_corrupt_image"}
	}
	fields := map[string]string{}
	for _, line := range strings.Split(string(header), "\n") {
		if key, value, ok := strings.Cut(line, ": "); ok {
			fields[key] = value
		}
	}
	width, _ := strconv.ParseInt(fields["width"], 10, 64)
	height, _ := strconv.ParseInt(fields["height"], 10, 64)
	if width < 1 || height < 1 || width > s.MaxPixels/height {
		return result, jobs.PermanentError{Code: "image_dimensions_exceeded"}
	}
	result.Metadata["width"] = width
	result.Metadata["height"] = height
	pages, pageErr := strconv.Atoi(fields["n-pages"])
	// Unknown loaders/animated/multipage sources remain preserved. In particular
	// HEIF auxiliary images and TIFF pages must not silently become one frame.
	loader := fields["vips-loader"]
	result.Metadata["economy_safe"] = (loader == "jpegload" ||
		(loader == "pngload" && staticPNG(input)) ||
		(loader == "webpload" && pageErr == nil && pages == 1)) &&
		(fields["n-pages"] == "" || (pageErr == nil && pages == 1))
	if location := exifLocation(fields); location != nil {
		result.Metadata["location"] = location
	}
	if capture := exifCapture(fields); capture != nil {
		result.Metadata["capture_time"] = capture
	}
	for _, spec := range []struct {
		role, file, size string
		pixels           int
	}{{"THUMBNAIL", "thumbnail.webp", "480x480>", 480}, {"DISPLAY", "display.webp", "1920x1920>", 1920}} {
		_, e = s.run(
			ctx,
			input,
			output,
			"vipsthumbnail",
			"/input",
			"--size",
			spec.size,
			"--export-profile",
			"srgb",
			"--output",
			"/work/"+spec.file+"[Q=82,strip]",
			"--vips-cache-max-memory=67108864",
			"--vips-cache-max=0",
		)
		if e != nil {
			return result, jobs.PermanentError{Code: "image_conversion_failed"}
		}
		v := media.Variant{
			Role:      spec.role,
			Mime:      "image/webp",
			Path:      filepath.Join(output, spec.file),
			Sanitized: true,
		}
		// Read actual derivative dimensions after autorotation, never copy EXIF size.
		dims, e := s.run(ctx, v.Path, output, "vipsheader", "-a", "/input")
		if e != nil {
			return result, e
		}
		for _, line := range strings.Split(string(dims), "\n") {
			if strings.HasPrefix(line, "width: ") {
				v.Width, _ = strconv.Atoi(strings.TrimPrefix(line, "width: "))
			}
			if strings.HasPrefix(line, "height: ") {
				v.Height, _ = strconv.Atoi(strings.TrimPrefix(line, "height: "))
			}
			if strings.Contains(strings.ToLower(line), "gps") {
				return result, fmt.Errorf("derivative contains GPS metadata")
			}
		}
		result.Variants = append(result.Variants, v)
	}
	return result, nil
}

var rationals = regexp.MustCompile(`([0-9]+(?:\.[0-9]+)?)/([0-9]+)`)

func exifAngle(value string) (float64, bool) {
	parts := rationals.FindAllStringSubmatch(value, 3)
	if len(parts) != 3 {
		return 0, false
	}
	sum := 0.0
	divisor := 1.0
	for _, p := range parts {
		a, _ := strconv.ParseFloat(p[1], 64)
		b, _ := strconv.ParseFloat(p[2], 64)
		if b == 0 {
			return 0, false
		}
		sum += a / b / divisor
		divisor *= 60
	}
	return sum, true
}

func exifLocation(fields map[string]string) map[string]any {
	lat, ok := exifAngle(fields["exif-ifd3-GPSLatitude"])
	if !ok {
		return nil
	}
	lon, ok := exifAngle(fields["exif-ifd3-GPSLongitude"])
	if !ok {
		return nil
	}
	if strings.HasPrefix(fields["exif-ifd3-GPSLatitudeRef"], "S") {
		lat = -lat
	}
	if strings.HasPrefix(fields["exif-ifd3-GPSLongitudeRef"], "W") {
		lon = -lon
	}
	if math.IsNaN(lat) || math.IsNaN(lon) || math.IsInf(lat, 0) || math.IsInf(lon, 0) || lat < -90 ||
		lat > 90 ||
		lon < -180 ||
		lon > 180 {
		return nil
	}
	return map[string]any{"lat": lat, "lon": lon, "source": "EXIF_ACCEPTED"}
}

type probeStream struct {
	Type        string            `json:"codec_type"`
	Width       int               `json:"width"`
	Height      int               `json:"height"`
	Codec       string            `json:"codec_name"`
	PixelFormat string            `json:"pix_fmt"`
	Profile     string            `json:"profile"`
	Level       int               `json:"level"`
	Channels    int               `json:"channels"`
	SampleRate  string            `json:"sample_rate"`
	FrameRate   string            `json:"avg_frame_rate"`
	Tags        map[string]string `json:"tags"`
	SideData    []struct {
		Rotation float64 `json:"rotation"`
	} `json:"side_data_list"`
}

type probeResult struct {
	Streams []probeStream `json:"streams"`
	Format  struct {
		Name     string            `json:"format_name"`
		Duration string            `json:"duration"`
		Tags     map[string]string `json:"tags"`
	} `json:"format"`
}

func copyVideo(stream probeStream) bool {
	if stream.Codec != "h264" || stream.PixelFormat != "yuv420p" || stream.Width < 1 || stream.Width > 1280 ||
		stream.Height < 1 ||
		stream.Height > 720 ||
		stream.Level < 1 ||
		stream.Level > 41 {
		return false
	}
	if stream.Profile != "Constrained Baseline" && stream.Profile != "Baseline" && stream.Profile != "Main" &&
		stream.Profile != "High" {
		return false
	}
	if rotation := stream.Tags["rotate"]; rotation != "" && rotation != "0" {
		return false
	}
	for _, data := range stream.SideData {
		if data.Rotation != 0 {
			return false
		}
	}
	n, d, ok := strings.Cut(stream.FrameRate, "/")
	if !ok {
		return false
	}
	numerator, e1 := strconv.ParseFloat(n, 64)
	denominator, e2 := strconv.ParseFloat(d, 64)
	return e1 == nil && e2 == nil && denominator > 0 && numerator > 0 && numerator/denominator <= 60
}

func copyAudio(stream probeStream) bool {
	rate, err := strconv.Atoi(stream.SampleRate)
	return stream.Codec == "aac" && stream.Profile == "LC" && stream.Channels > 0 && stream.Channels <= 2 &&
		err == nil &&
		rate > 0 &&
		rate <= 48000
}

func (s Sandbox) av(ctx context.Context, input, output, kind string) (Result, error) {
	result := Result{Metadata: map[string]any{}}
	b, e := s.run(
		ctx,
		input,
		output,
		"ffprobe",
		"-v",
		"error",
		"-protocol_whitelist",
		"file,pipe",
		"-show_format",
		"-show_streams",
		"-of",
		"json",
		"/input",
	)
	if e != nil {
		return result, jobs.PermanentError{Code: "unsupported_or_corrupt_media"}
	}
	var probe probeResult
	if json.Unmarshal(b, &probe) != nil {
		return result, jobs.PermanentError{Code: "invalid_media_probe"}
	}
	duration, e := strconv.ParseFloat(probe.Format.Duration, 64)
	if (probe.Format.Duration == "" || probe.Format.Duration == "N/A") &&
		strings.Contains(probe.Format.Name, "matroska") {
		// Browser MediaRecorder produces streaming WebM without a duration header.
		// A packet copy gives it a seekable index without decoding or changing the
		// original. Scan the complete stream: truncating a scan could incorrectly
		// admit an overlong file. The same CPU, file, memory and context limits apply.
		duration, e = s.streamDuration(ctx, input, output)
	}
	if e != nil || math.IsNaN(duration) || math.IsInf(duration, 0) || duration <= 0 ||
		duration > s.MaxDuration.Seconds() {
		return result, jobs.PermanentError{Code: "media_duration_exceeded"}
	}
	width, height, hasAudio := 0, 0, false
	var videoStream, audioStream probeStream
	for _, stream := range probe.Streams {
		if stream.Type == "video" && width == 0 {
			width, height = stream.Width, stream.Height
			videoStream = stream
		}
		if stream.Type == "audio" && !hasAudio {
			audioStream = stream
			hasAudio = true
		}
	}
	if kind == "VIDEO" && (width < 1 || height < 1 || int64(width) > s.MaxPixels/int64(height)) {
		return result, jobs.PermanentError{Code: "video_dimensions_exceeded"}
	}
	if kind == "AUDIO" && !hasAudio {
		return result, jobs.PermanentError{Code: "audio_stream_missing"}
	}
	result.Metadata["duration_ms"] = int64(duration * 1000)
	result.Metadata["width"] = width
	result.Metadata["height"] = height
	if value := probe.Format.Tags["creation_time"]; value != "" {
		if t, e := time.Parse(time.RFC3339Nano, value); e == nil {
			result.Metadata["capture_time"] = map[string]any{
				"local":           t.UTC().Format("2006-01-02T15:04:05"),
				"timezone":        "UTC",
				"timezone_status": "KNOWN_ZONE",
				"precision":       "INSTANT",
				"source":          "EXIF_ACCEPTED",
			}
		}
	}
	for _, key := range []string{"com.apple.quicktime.location.ISO6709", "location", "location-eng"} {
		if point := iso6709(probe.Format.Tags[key]); point != nil {
			result.Metadata["location"] = point
			break
		}
	}
	base := []string{
		"-v",
		"error",
		"-nostdin",
		"-y",
		"-protocol_whitelist",
		"file,pipe",
		"-threads",
		"2",
		"-i",
		"/input",
		"-map_metadata",
		"-1",
		"-map_metadata:s",
		"-1",
		"-map_chapters",
		"-1",
		"-sn",
		"-dn",
	}
	playback, mime := "playback.mp4", "video/mp4"
	args := append([]string{}, base...)
	if kind == "VIDEO" {
		args = append(args, "-map", "0:v:0", "-map", "0:a:0?")
		if copyVideo(videoStream) {
			// Drop SEI user data along with container/stream metadata before sharing.
			args = append(args, "-c:v", "copy", "-bsf:v", "filter_units=remove_types=6")
			result.Metadata["video_processing"] = "REMUX"
		} else {
			args = append(
				args,
				"-vf",
				"scale=w='min(1280,iw)':h='min(720,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2",
				"-c:v",
				"libx264",
				"-preset",
				"veryfast",
				"-crf",
				"24",
				"-pix_fmt",
				"yuv420p",
				"-threads",
				"2",
			)
			result.Metadata["video_processing"] = "TRANSCODE"
		}
	} else {
		playback, mime = "playback.m4a", "audio/mp4"
		args = append(args, "-map", "0:a:0", "-vn")
	}
	if kind == "AUDIO" && audioStream.Codec == "mp3" {
		playback, mime = "playback.mp3", "audio/mpeg"
		args = append(args, "-c:a", "copy", "-id3v2_version", "0", "-write_id3v1", "0")
		result.Metadata["audio_processing"] = "REMUX"
	} else if kind == "AUDIO" && audioStream.Codec == "opus" && audioStream.Channels > 0 && audioStream.Channels <= 2 {
		// WebM preserves Opus discard padding from both Ogg and WebM inputs.
		// Repackaging WebM into Ogg with FFmpeg 6 can append decoded samples.
		playback, mime = "playback.webm", "audio/webm"
		args = append(args, "-c:a", "copy")
		result.Metadata["audio_processing"] = "REMUX"
	} else {
		if hasAudio && copyAudio(audioStream) {
			args = append(args, "-c:a", "copy")
			result.Metadata["audio_processing"] = "REMUX"
		} else if hasAudio {
			args = append(args, "-c:a", "aac", "-b:a", "128k", "-ac", "2", "-ar", "48000")
			result.Metadata["audio_processing"] = "TRANSCODE"
		}
		args = append(args, "-movflags", "+faststart")
	}

	args = append(args, "/work/"+playback)
	if _, e = s.run(ctx, input, output, "ffmpeg", args...); e != nil {
		return result, jobs.PermanentError{Code: "media_conversion_failed"}
	}
	checked, err := s.run(
		ctx,
		filepath.Join(output, playback),
		output,
		"ffprobe",
		"-v",
		"error",
		"-protocol_whitelist",
		"file,pipe",
		"-show_format",
		"-show_streams",
		"-of",
		"json",
		"/input",
	)
	if err != nil {
		return result, jobs.PermanentError{Code: "invalid_derivative"}
	}
	var derivative probeResult
	if json.Unmarshal(checked, &derivative) != nil || privateAVMetadata(derivative) {
		return result, jobs.PermanentError{Code: "unsafe_derivative_metadata"}
	}
	copyDuration, durationErr := strconv.ParseFloat(derivative.Format.Duration, 64)
	expectedStreams := 1
	if kind == "VIDEO" && hasAudio {
		expectedStreams++
	}
	result.Metadata["economy_safe"] = len(probe.Streams) == expectedStreams &&
		len(derivative.Streams) == expectedStreams &&
		durationErr == nil &&
		math.Abs(copyDuration-duration) <= math.Max(0.25, duration*0.001)
	result.Mime = mime
	result.Variants = append(
		result.Variants,
		media.Variant{
			Role:       "PLAYBACK",
			Mime:       mime,
			Path:       filepath.Join(output, playback),
			DurationMS: int64(duration * 1000),
			Sanitized:  true,
		},
	)
	if kind == "VIDEO" {
		args = append(
			append([]string{}, base...),
			"-map",
			"0:v:0",
			"-frames:v",
			"1",
			"-vf",
			"scale=w='min(960,iw)':h='min(540,ih)':force_original_aspect_ratio=decrease",
			"-c:v",
			"libwebp",
			"-quality",
			"80",
			"/work/poster.webp",
		)
		if _, e = s.run(ctx, input, output, "ffmpeg", args...); e != nil {
			return result, jobs.PermanentError{Code: "poster_conversion_failed"}
		}
		result.Variants = append(
			result.Variants,
			media.Variant{
				Role:      "POSTER",
				Mime:      "image/webp",
				Path:      filepath.Join(output, "poster.webp"),
				Sanitized: true,
			},
		)
	}
	// Structural checks happen before the worker publishes any object reference.
	for _, v := range result.Variants {
		info, e := os.Stat(v.Path)
		if e != nil || info.Size() == 0 {
			return result, jobs.PermanentError{Code: "empty_derivative"}
		}
	}
	return result, nil
}

func (s Sandbox) streamDuration(ctx context.Context, input, output string) (float64, error) {
	path := filepath.Join(output, "duration-probe.mkv")
	defer os.Remove(path)
	_, err := s.run(
		ctx,
		input,
		output,
		"ffmpeg",
		"-v",
		"error",
		"-nostdin",
		"-y",
		"-protocol_whitelist",
		"file,pipe",
		"-i",
		"/input",
		"-map",
		"0:v:0?",
		"-map",
		"0:a:0?",
		"-c",
		"copy",
		"-map_metadata",
		"-1",
		"-map_chapters",
		"-1",
		"/work/duration-probe.mkv",
	)
	if err != nil {
		return 0, err
	}
	b, err := s.run(
		ctx,
		path,
		output,
		"ffprobe",
		"-v",
		"error",
		"-protocol_whitelist",
		"file,pipe",
		"-show_entries",
		"format=duration",
		"-of",
		"json",
		"/input",
	)
	if err != nil {
		return 0, err
	}
	var result probeResult
	if err = json.Unmarshal(b, &result); err != nil {
		return 0, err
	}
	return strconv.ParseFloat(result.Format.Duration, 64)
}

var isoLocation = regexp.MustCompile(
	`^([+-][0-9]{2}(?:\.[0-9]+)?)([+-][0-9]{3}(?:\.[0-9]+)?)(?:[+-][0-9]+(?:\.[0-9]+)?)?/$`,
)

func iso6709(value string) map[string]any {
	parts := isoLocation.FindStringSubmatch(value)
	if len(parts) != 3 {
		return nil
	}
	lat, e1 := strconv.ParseFloat(parts[1], 64)
	lon, e2 := strconv.ParseFloat(parts[2], 64)
	if e1 != nil || e2 != nil || math.Abs(lat) > 90 || math.Abs(lon) > 180 {
		return nil
	}
	return map[string]any{"lat": lat, "lon": lon, "source": "EXIF_ACCEPTED"}
}

func privateAVMetadata(probe probeResult) bool {
	sensitive := func(tags map[string]string) bool {
		for name := range tags {
			name = strings.ToLower(name)
			if strings.Contains(name, "location") || strings.Contains(name, "gps") ||
				strings.Contains(name, "creation_time") ||
				name == "title" ||
				name == "comment" ||
				name == "artist" {
				return true
			}
		}
		return false
	}
	if sensitive(probe.Format.Tags) {
		return true
	}
	for _, stream := range probe.Streams {
		if sensitive(stream.Tags) {
			return true
		}
	}
	return false
}
