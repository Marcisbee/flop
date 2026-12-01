package images

import (
	"bytes"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	// Register image format decoders.
	_ "image/gif"

	"golang.org/x/image/draw"
)

type ThumbSize struct {
	Width  int
	Height int
}

// Decode limits guard against decompression bombs: a tiny file can declare
// enormous dimensions and force a process-scale allocation during Decode.
// Fields may lower or raise the default pixel limit, but never above the hard
// ceiling. At the eight-byte worst case used by supported decoders, the
// default and ceiling reserve about 96 MiB and 128 MiB respectively.
const (
	MaxImageDimension       = 20000
	DefaultMaxImagePixels   = 12_000_000
	MaxImagePixels          = 16_000_000
	decodedBytesPerPixel    = 8
	decodeMemoryBudgetBytes = 128 << 20
)

// ValidateDimensions rejects images whose declared dimensions exceed the
// default decode limits.
func ValidateDimensions(width, height int) error {
	return ValidateDimensionsWithLimit(width, height, 0)
}

// ValidateDimensionsWithLimit rejects images whose declared dimensions exceed
// the field's configured limit. Values <= 0 select DefaultMaxImagePixels.
func ValidateDimensionsWithLimit(width, height int, configuredMaxPixels int64) error {
	maxPixels, err := effectiveMaxImagePixels(configuredMaxPixels)
	if err != nil {
		return err
	}
	if width <= 0 || height <= 0 {
		return fmt.Errorf("invalid image dimensions %dx%d", width, height)
	}
	if width > MaxImageDimension || height > MaxImageDimension {
		return fmt.Errorf("image dimensions %dx%d exceed the %dpx side limit", width, height, MaxImageDimension)
	}
	if int64(width)*int64(height) > maxPixels {
		return fmt.Errorf("image dimensions %dx%d exceed the %d pixel limit", width, height, maxPixels)
	}
	return nil
}

func effectiveMaxImagePixels(configured int64) (int64, error) {
	if configured <= 0 {
		return DefaultMaxImagePixels, nil
	}
	if configured > MaxImagePixels {
		return 0, fmt.Errorf("configured image pixel limit %d exceeds safe maximum %d", configured, MaxImagePixels)
	}
	return configured, nil
}

type weightedBudget struct {
	mu       sync.Mutex
	cond     *sync.Cond
	capacity int64
	used     int64
}

func newWeightedBudget(capacity int64) *weightedBudget {
	b := &weightedBudget{capacity: capacity}
	b.cond = sync.NewCond(&b.mu)
	return b
}

func (b *weightedBudget) acquire(weight int64) func() {
	b.mu.Lock()
	for b.used+weight > b.capacity {
		b.cond.Wait()
	}
	b.used += weight
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.used -= weight
			b.cond.Broadcast()
			b.mu.Unlock()
		})
	}
}

var processDecodeBudget = newWeightedBudget(decodeMemoryBudgetBytes)

// DecodeWithLimit admits a full decode only after reserving its estimated RGBA
// footprint from the process-wide memory budget. The caller must release the
// reservation after it has finished using the decoded image.
func DecodeWithLimit(src io.Reader, width, height int, configuredMaxPixels int64) (image.Image, string, func(), error) {
	if err := ValidateDimensionsWithLimit(width, height, configuredMaxPixels); err != nil {
		return nil, "", nil, err
	}
	weight := int64(width) * int64(height) * decodedBytesPerPixel
	release := processDecodeBudget.acquire(weight)
	img, format, err := image.Decode(src)
	if err != nil {
		release()
		return nil, "", nil, err
	}
	return img, format, release, nil
}

type ResizeMode string

const (
	ResizeContain ResizeMode = "contain"
	ResizeCover   ResizeMode = "cover"
)

func ParseThumbSize(s string) (ThumbSize, error) {
	parts := strings.SplitN(strings.ToLower(s), "x", 2)
	if len(parts) != 2 {
		return ThumbSize{}, fmt.Errorf("invalid thumb size %q: expected WxH", s)
	}
	w, err := strconv.Atoi(parts[0])
	if err != nil || w < 0 {
		return ThumbSize{}, fmt.Errorf("invalid thumb width in %q", s)
	}
	h, err := strconv.Atoi(parts[1])
	if err != nil || h < 0 {
		return ThumbSize{}, fmt.Errorf("invalid thumb height in %q", s)
	}
	if w == 0 && h == 0 {
		return ThumbSize{}, fmt.Errorf("thumb size %q: both width and height are 0", s)
	}
	return ThumbSize{Width: w, Height: h}, nil
}

func ThumbPath(dataDir, table, rowID, field, filename string, size ThumbSize) string {
	name := fmt.Sprintf("%dx%d_%s", size.Width, size.Height, filename)
	return filepath.Join(dataDir, "_thumbs", table, rowID, field, name)
}

type thumbFlight struct {
	done    chan struct{}
	err     error
	waiters int
}

var (
	thumbFlightsMu sync.Mutex
	thumbFlights   = make(map[string]*thumbFlight)
)

func GenerateThumb(srcPath, destPath string, size ThumbSize) error {
	return GenerateThumbWithLimit(srcPath, destPath, size, 0)
}

// GenerateThumbWithLimit coalesces concurrent work for the same destination,
// so one source decode supplies every waiter for a cache miss.
func GenerateThumbWithLimit(srcPath, destPath string, size ThumbSize, maxPixels int64) error {
	key := filepath.Clean(destPath)
	return coalesceThumbGeneration(key, func() error {
		return generateThumb(srcPath, destPath, size, maxPixels)
	})
}

func coalesceThumbGeneration(key string, generate func() error) error {
	thumbFlightsMu.Lock()
	if active := thumbFlights[key]; active != nil {
		active.waiters++
		thumbFlightsMu.Unlock()
		<-active.done
		return active.err
	}
	flight := &thumbFlight{done: make(chan struct{})}
	thumbFlights[key] = flight
	thumbFlightsMu.Unlock()

	flight.err = generate()
	thumbFlightsMu.Lock()
	delete(thumbFlights, key)
	close(flight.done)
	thumbFlightsMu.Unlock()
	return flight.err
}

func generateThumb(srcPath, destPath string, size ThumbSize, maxPixels int64) error {
	if info, err := os.Stat(destPath); err == nil && !info.IsDir() {
		return nil
	} else if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("stat thumb: %w", err)
	}

	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}
	defer src.Close()

	// Check the declared dimensions before decoding so a crafted header
	// cannot force a huge allocation.
	cfg, _, err := image.DecodeConfig(src)
	if err != nil {
		return fmt.Errorf("decode image config: %w", err)
	}
	if err := ValidateDimensionsWithLimit(cfg.Width, cfg.Height, maxPixels); err != nil {
		return err
	}
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind source: %w", err)
	}

	img, _, release, err := DecodeWithLimit(src, cfg.Width, cfg.Height, maxPixels)
	if err != nil {
		return fmt.Errorf("decode image: %w", err)
	}
	defer release()

	data, _, err := ResizeEncodedImage(img, filepath.Ext(destPath), size, ResizeContain)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(destPath, data); err != nil {
		return fmt.Errorf("write thumb: %w", err)
	}
	return nil
}

func writeFileAtomic(destPath string, data []byte) error {
	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("mkdir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".thumb-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if err := tmp.Chmod(0644); err != nil {
		_ = tmp.Close()
		return err
	}
	n, err := tmp.Write(data)
	if err != nil {
		_ = tmp.Close()
		return err
	}
	if n != len(data) {
		_ = tmp.Close()
		return io.ErrShortWrite
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, destPath)
}

func ReadDimensions(path string) (int, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	cfg, _, err := image.DecodeConfig(f)
	if err != nil {
		return 0, 0, err
	}
	return cfg.Width, cfg.Height, nil
}

func ResizeEncodedImage(img image.Image, ext string, size ThumbSize, mode ResizeMode) ([]byte, string, error) {
	bounds := img.Bounds()
	newW, newH := calcOutputDimensions(bounds.Dx(), bounds.Dy(), size, mode)
	if newW <= 0 || newH <= 0 {
		return nil, "", fmt.Errorf("invalid computed dimensions: %dx%d", newW, newH)
	}

	dst := image.NewRGBA(image.Rect(0, 0, newW, newH))
	if normalizeResizeMode(mode) == ResizeCover && size.Width > 0 && size.Height > 0 {
		srcRect := coverSourceRect(bounds, newW, newH)
		draw.CatmullRom.Scale(dst, dst.Bounds(), img, srcRect, draw.Over, nil)
	} else {
		draw.CatmullRom.Scale(dst, dst.Bounds(), img, bounds, draw.Over, nil)
	}

	normalizedExt := normalizeOutputExt(ext)
	var buf bytes.Buffer
	switch normalizedExt {
	case ".png":
		if err := png.Encode(&buf, dst); err != nil {
			return nil, "", err
		}
	default:
		if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 85}); err != nil {
			return nil, "", err
		}
		normalizedExt = ".jpg"
	}
	return buf.Bytes(), normalizedExt, nil
}

func IsThumbAllowed(size string, allowed []string) bool {
	for _, a := range allowed {
		if strings.EqualFold(a, size) {
			return true
		}
	}
	return false
}

func calcOutputDimensions(origW, origH int, size ThumbSize, mode ResizeMode) (int, int) {
	if normalizeResizeMode(mode) == ResizeCover && size.Width > 0 && size.Height > 0 {
		return size.Width, size.Height
	}
	return calcContainDimensions(origW, origH, size)
}

func calcContainDimensions(origW, origH int, size ThumbSize) (int, int) {
	w, h := size.Width, size.Height
	if w == 0 && h == 0 {
		return origW, origH
	}
	if w == 0 {
		w = origW * h / origH
	} else if h == 0 {
		h = origH * w / origW
	} else {
		ratioW := float64(w) / float64(origW)
		ratioH := float64(h) / float64(origH)
		if ratioW < ratioH {
			h = int(float64(origH) * ratioW)
		} else {
			w = int(float64(origW) * ratioH)
		}
	}
	if w < 1 {
		w = 1
	}
	if h < 1 {
		h = 1
	}
	return w, h
}

func coverSourceRect(bounds image.Rectangle, targetW, targetH int) image.Rectangle {
	origW := bounds.Dx()
	origH := bounds.Dy()
	if origW <= 0 || origH <= 0 || targetW <= 0 || targetH <= 0 {
		return bounds
	}
	srcW := origW
	srcH := origH
	targetRatio := float64(targetW) / float64(targetH)
	srcRatio := float64(origW) / float64(origH)
	if srcRatio > targetRatio {
		srcW = int(float64(origH) * targetRatio)
		if srcW < 1 {
			srcW = 1
		}
	} else if srcRatio < targetRatio {
		srcH = int(float64(origW) / targetRatio)
		if srcH < 1 {
			srcH = 1
		}
	}
	minX := bounds.Min.X + (origW-srcW)/2
	minY := bounds.Min.Y + (origH-srcH)/2
	return image.Rect(minX, minY, minX+srcW, minY+srcH)
}

func normalizeResizeMode(mode ResizeMode) ResizeMode {
	switch strings.ToLower(strings.TrimSpace(string(mode))) {
	case string(ResizeCover):
		return ResizeCover
	default:
		return ResizeContain
	}
}

func normalizeOutputExt(ext string) string {
	switch strings.ToLower(strings.TrimSpace(ext)) {
	case ".png":
		return ".png"
	case ".jpg", ".jpeg":
		return ".jpg"
	default:
		return ".jpg"
	}
}
