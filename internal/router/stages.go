package router

import "strings"

const (
	StageThumbnail = "thumbnail"
	StageOCR       = "ocr"
	StageTranscode = "transcode"
)

// StagesFor decides which stages a file needs based on its MIME type.
// Decisions are intentionally simple and boring; record changes in README.
func StagesFor(mime string) []string {
	mime = strings.ToLower(strings.TrimSpace(strings.Split(mime, ";")[0]))
	switch {
	case strings.HasPrefix(mime, "image/"):
		return []string{StageThumbnail, StageOCR}
	case mime == "application/pdf":
		return []string{StageOCR}
	case strings.HasPrefix(mime, "video/"):
		return []string{StageThumbnail, StageTranscode}
	default:
		// Unknown document types still get a best-effort OCR pass.
		return []string{StageOCR}
	}
}

func RequestedTopic(stage string) string {
	switch stage {
	case StageThumbnail:
		return "thumbnail.requested"
	case StageOCR:
		return "ocr.requested"
	case StageTranscode:
		return "transcode.requested"
	default:
		return ""
	}
}
