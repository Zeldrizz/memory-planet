package identity

type IDsRequest struct {
	IDs []string `json:"ids"`
}
type StatusBatch struct {
	Items []AccountStatus `json:"items"`
}
type ProfileCard struct {
	ID          string `json:"id"`
	Handle      string `json:"handle"`
	DisplayName string `json:"display_name"`
	Avatar      string `json:"avatar"`
	Version     int64  `json:"version"`
}
type ProfileBatch struct {
	Items []ProfileCard `json:"items"`
}
