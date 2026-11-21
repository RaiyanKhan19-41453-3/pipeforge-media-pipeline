package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/image/draw"
	"golang.org/x/image/font"
	"golang.org/x/image/font/basicfont"
	"golang.org/x/image/math/fixed"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/config"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

const demoKey = "pf_demo_key_123"

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()

	gateway := config.Get("GATEWAY_URL", "http://gateway:8080")
	if err := waitHealthy(ctx, gateway+"/healthz"); err != nil {
		fail("gateway health: %v", err)
	}
	fmt.Println("OK gateway healthy")

	img := makeTextImage("PIPEFORGE 12345")
	var jb bytes.Buffer
	if err := jpeg.Encode(&jb, img, &jpeg.Options{Quality: 95}); err != nil {
		fail("encode jpeg: %v", err)
	}

	var respBody []byte
	for attempt := 0; attempt < 10; attempt++ {
		body := &bytes.Buffer{}
		mw := multipart.NewWriter(body)
		part, err := mw.CreateFormFile("file", "integration.jpg")
		if err != nil {
			fail("multipart: %v", err)
		}
		part.Write(jb.Bytes())
		mw.Close()

		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gateway+"/v1/files", body)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		req.Header.Set("X-API-Key", demoKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			fail("upload: %v", err)
		}
		respBody, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusAccepted {
			break
		}
		if resp.StatusCode != http.StatusBadGateway && resp.StatusCode != http.StatusServiceUnavailable {
			fail("upload status %d: %s", resp.StatusCode, string(respBody))
		}
		// Upstream containers may still be starting; retry with backoff.
		time.Sleep(2 * time.Second)
	}
	if len(respBody) == 0 || !bytes.Contains(respBody, []byte("file_id")) {
		fail("upload did not succeed: %s", string(respBody))
	}
	var uploaded struct {
		FileID string `json:"file_id"`
		JobID  string `json:"job_id"`
	}
	if err := json.Unmarshal(respBody, &uploaded); err != nil || uploaded.FileID == "" {
		fail("upload response: %s", string(respBody))
	}
	fmt.Printf("OK uploaded file %s\n", uploaded.FileID)

	// Poll the job until the router reports completion.
	deadline := time.Now().Add(180 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		getReq, _ := http.NewRequestWithContext(ctx, http.MethodGet,
			gateway+"/v1/jobs/"+uploaded.JobID, nil)
		getReq.Header.Set("X-API-Key", demoKey)
		r, err := http.DefaultClient.Do(getReq)
		if err == nil {
			b, _ := io.ReadAll(r.Body)
			r.Body.Close()
			last = string(b)
			var job struct {
				Status string `json:"status"`
			}
			if json.Unmarshal(b, &job) == nil && job.Status == "completed" {
				fmt.Println("OK job completed")
				goto verify
			}
		}
		time.Sleep(2 * time.Second)
	}
	fail("job did not complete in time; last response: %s", last)

verify:
	st, err := storage.New(
		config.MustGet("MINIO_ENDPOINT"),
		config.MustGet("MINIO_ACCESS_KEY"),
		config.MustGet("MINIO_SECRET_KEY"),
		config.Get("MINIO_BUCKET", "pipeforge"),
		config.GetBool("MINIO_SECURE", false),
	)
	if err != nil {
		fail("minio: %v", err)
	}
	keys, err := st.List(ctx, "derived/"+uploaded.FileID+"/")
	if err != nil {
		fail("list derived: %v", err)
	}
	thumbs := 0
	for _, k := range keys {
		if strings.HasPrefix(k, "derived/"+uploaded.FileID+"/thumb_") {
			thumbs++
		}
	}
	if thumbs < 2 {
		fail("expected >=2 thumbnails, got %d (keys: %v)", thumbs, keys)
	}
	fmt.Printf("OK %d thumbnails in MinIO\n", thumbs)

	pool, err := pgxpool.New(ctx, config.MustGet("OCR_DATABASE_URL"))
	if err != nil {
		fail("ocr db: %v", err)
	}
	defer pool.Close()
	var text string
	err = pool.QueryRow(ctx, `SELECT text_content FROM ocr_results WHERE file_id=$1`, uploaded.FileID).Scan(&text)
	if err != nil {
		fail("ocr result: %v", err)
	}
	if strings.TrimSpace(text) == "" {
		fail("ocr text empty")
	}
	fmt.Printf("OK OCR text stored (%d chars): %q\n", len(text), strings.TrimSpace(text))

	fmt.Println("INTEGRATION PASSED")
}

func waitHealthy(ctx context.Context, url string) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func makeTextImage(text string) image.Image {
	img := image.NewRGBA(image.Rect(0, 0, 800, 200))
	draw.Draw(img, img.Bounds(), &image.Uniform{color.White}, image.Point{}, draw.Src)
	d := &font.Drawer{
		Dst:  img,
		Src:  image.NewUniform(color.Black),
		Face: basicfont.Face7x13,
		Dot:  fixed.P(30, 100),
	}
	d.DrawString(text)
	return img
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "INTEGRATION FAILED: "+format+"\n", args...)
	os.Exit(1)
}
