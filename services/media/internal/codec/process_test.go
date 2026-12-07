package codec

import "testing"

func TestRemuxRequiresCompatibleUnrotatedStreams(t *testing.T) {
	compatible := probeStream{
		Codec:       "h264",
		PixelFormat: "yuv420p",
		Profile:     "High",
		Level:       31,
		Width:       1280,
		Height:      720,
		FrameRate:   "30000/1001",
	}
	if !copyVideo(compatible) {
		t.Fatal("compatible H264 would be recompressed")
	}
	for _, mutate := range []func(*probeStream){
		func(s *probeStream) { s.Width = 1920 },
		func(s *probeStream) { s.Tags = map[string]string{"rotate": "90"} },
		func(s *probeStream) { s.PixelFormat = "yuv420p10le" },
		func(s *probeStream) { s.FrameRate = "0/0" },
		func(s *probeStream) { s.Codec = "hevc" },
	} {
		altered := compatible
		mutate(&altered)
		if copyVideo(altered) {
			t.Fatal("incompatible stream accepted", altered)
		}
	}
	if !copyAudio(probeStream{Codec: "aac", Profile: "LC", Channels: 2, SampleRate: "48000"}) ||
		copyAudio(probeStream{Codec: "aac", Profile: "HE-AAC", Channels: 6, SampleRate: "96000"}) {
		t.Fatal("wrong AAC compatibility decision")
	}
}

func TestLocationProposalsValidateISO6709(t *testing.T) {
	point := iso6709("+37.5695+126.9788+020.0/")
	if point == nil || point["lat"] != 37.5695 || point["lon"] != 126.9788 {
		t.Fatal(point)
	}
	for _, input := range []string{"", "+91.0+126.0/", "+37.0+181.0/", "+NaN+126.0/", "37.5695,126.9788", "+3734.00+12658.00/"} {
		if iso6709(input) != nil {
			t.Fatal("invalid location accepted", input)
		}
	}
}
