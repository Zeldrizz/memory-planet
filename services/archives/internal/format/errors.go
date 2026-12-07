package format

type InvalidArchive struct{ Code string }

func (e InvalidArchive) Error() string { return e.Code }
func invalid(code string) error        { return InvalidArchive{code} }
