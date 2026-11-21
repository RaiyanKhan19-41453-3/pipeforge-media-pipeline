package transcode

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/events"
	"github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/pkg/storage"
)

type Processor struct {
	Storage *storage.Client
	TmpDir  string
	MaxHeight int
}

type probe struct {
	width, height int
	duration      float64
}

func (p *Processor) Process(ctx context.Context, ev events.Event) (events.Event, error) {
	dir, err := os.MkdirTemp(p.TmpDir, "pf-transcode-")
	if err != nil {
		return ev, err
	}
	defer os.RemoveAll(dir)

	in := filepath.Join(dir, "input")
	out := filepath.Join(dir, "output.mp4")
	if err := p.Storage.DownloadTo(ctx, ev.ObjectKey, in); err != nil {
		return ev, fmt.Errorf("download source: %w", err)
	}

	info, err := probeFile(ctx, in)
	if err != nil {
		return ev, err
	}
	maxH := p.MaxHeight
	if maxH <= 0 {
		maxH = 720
	}

	args := []string{"-y", "-loglevel", "error", "-i", in}
	if info.height > maxH && info.height > 0 {
		w := even(info.width * maxH / info.height)
		args = append(args, "-vf", fmt.Sprintf("scale=%d:%d", w, maxH))
	}
	args = append(args,
		"-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
		"-c:a", "aac", "-b:a", "128k",
		"-movflags", "+faststart", out)
	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	if b, err := cmd.CombinedOutput(); err != nil {
		return ev, fmt.Errorf("ffmpeg transcode: %v: %s", err, string(b))
	}

	data, err := os.ReadFile(out)
	if err != nil {
		return ev, err
	}
	key := fmt.Sprintf("derived/%s/720p.mp4", ev.FileID)
	if err := p.Storage.Put(ctx, key, data, "video/mp4"); err != nil {
		return ev, err
	}
	ev.Artifacts = []string{key}
	ev.DurationSec = info.duration
	return ev, nil
}

func even(n int) int {
	if n%2 == 1 {
		n++
	}
	if n < 2 {
		return 2
	}
	return n
}

func probeFile(ctx context.Context, path string) (probe, error) {
	var p probe
	cmd := exec.CommandContext(ctx, "ffprobe", "-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "stream=width,height",
		"-show_entries", "format=duration",
		"-of", "default=nw=1:nk=1", path)
	b, err := cmd.Output()
	if err != nil {
		return p, fmt.Errorf("ffprobe: %w", err)
	}
	var nums []float64
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		v, err := strconv.ParseFloat(strings.TrimSpace(line), 64)
		if err == nil {
			nums = append(nums, v)
		}
	}
	if len(nums) >= 2 {
		p.width, p.height = int(nums[0]), int(nums[1])
	}
	for _, v := range nums {
		if v < 10000 && v > 0 && len(nums) >= 3 {
			p.duration = v
		}
	}
	// The last numeric value is normally format.duration.
	if len(nums) >= 3 {
		p.duration = nums[len(nums)-1]
	}
	return p, nil
}
