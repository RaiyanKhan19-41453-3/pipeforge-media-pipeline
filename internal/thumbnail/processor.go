package thumbnail

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/jpeg"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	_ "image/gif"
	_ "image/png"

	"golang.org/x/image/draw"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

var Sizes = []int{256, 512, 1024}

type Processor struct {
	Storage *storage.Client
	TmpDir  string
}

func (p *Processor) Process(ctx context.Context, ev events.Event) ([]string, error) {
	var src image.Image
	if strings.HasPrefix(ev.MIME, "video/") {
		frame, dir, err := p.firstFrame(ctx, ev)
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(dir)
		f, err := os.Open(frame)
		if err != nil {
			return nil, err
		}
		src, _, err = image.Decode(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("decode video frame: %w", err)
		}
	} else {
		data, err := p.Storage.GetBytes(ctx, ev.ObjectKey)
		if err != nil {
			return nil, fmt.Errorf("download source: %w", err)
		}
		src, _, err = image.Decode(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("decode image: %w", err)
		}
	}

	keys := make([]string, 0, len(Sizes))
	for _, size := range Sizes {
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, fit(src, size), &jpeg.Options{Quality: 82}); err != nil {
			return nil, err
		}
		key := fmt.Sprintf("derived/%s/thumb_%d.jpg", ev.FileID, size)
		if err := p.Storage.Put(ctx, key, buf.Bytes(), "image/jpeg"); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func fit(src image.Image, max int) image.Image {
	b := src.Bounds()
	w, h := float64(b.Dx()), float64(b.Dy())
	if w <= 0 || h <= 0 {
		return src
	}
	scale := math.Min(float64(max)/w, float64(max)/h)
	if scale > 1 {
		scale = 1 // never upscale
	}
	nw, nh := int(w*scale), int(h*scale)
	if nw < 1 {
		nw = 1
	}
	if nh < 1 {
		nh = 1
	}
	dst := image.NewRGBA(image.Rect(0, 0, nw, nh))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, b, draw.Over, nil)
	return dst
}

func (p *Processor) firstFrame(ctx context.Context, ev events.Event) (frame, dir string, err error) {
	dir, err = os.MkdirTemp(p.TmpDir, "pf-thumb-")
	if err != nil {
		return "", "", err
	}
	in := filepath.Join(dir, "input")
	out := filepath.Join(dir, "frame.png")
	if err := p.Storage.DownloadTo(ctx, ev.ObjectKey, in); err != nil {
		os.RemoveAll(dir)
		return "", "", err
	}
	cmd := exec.CommandContext(ctx, "ffmpeg", "-y", "-loglevel", "error",
		"-i", in, "-frames:v", "1", out)
	if b, err := cmd.CombinedOutput(); err != nil {
		os.RemoveAll(dir)
		return "", "", fmt.Errorf("ffmpeg first frame: %v: %s", err, string(b))
	}
	return out, dir, nil
}
