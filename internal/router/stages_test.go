package router

import (
	"reflect"
	"testing"
)

func TestStagesFor(t *testing.T) {
	tests := []struct {
		name string
		mime string
		want []string
	}{
		{"jpeg", "image/jpeg", []string{StageThumbnail, StageOCR}},
		{"png with params", "image/png; charset=binary", []string{StageThumbnail, StageOCR}},
		{"pdf", "application/pdf", []string{StageOCR}},
		{"mp4", "video/mp4", []string{StageThumbnail, StageTranscode}},
		{"webm", "video/webm", []string{StageThumbnail, StageTranscode}},
		{"unknown", "application/octet-stream", []string{StageOCR}},
		{"empty", "", []string{StageOCR}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := StagesFor(tc.mime)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("StagesFor(%q) = %v, want %v", tc.mime, got, tc.want)
			}
		})
	}
}

func TestRequestedTopic(t *testing.T) {
	tests := []struct{ stage, want string }{
		{StageThumbnail, "thumbnail.requested"},
		{StageOCR, "ocr.requested"},
		{StageTranscode, "transcode.requested"},
		{"bogus", ""},
	}
	for _, tc := range tests {
		if got := RequestedTopic(tc.stage); got != tc.want {
			t.Errorf("RequestedTopic(%q) = %q, want %q", tc.stage, got, tc.want)
		}
	}
}
