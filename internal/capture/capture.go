package capture

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"time"
)

var (
	ErrNotFound      = errors.New("capture not found")
	ErrInvalidCursor = errors.New("invalid cursor")
)

const (
	OmittedNotJSON         = "not_json"
	OmittedTooLarge        = "too_large"
	OmittedIncomplete      = "incomplete"
	OmittedUnsupportedType = "unsupported_content_type"
)

type Exchange struct {
	ServiceName string
	Environment string
	Method      string
	URL         string
	RequestID   string
	CaptureID   string

	RequestHeaders       http.Header
	RequestBody          []byte
	RequestBodyTruncated bool

	ResponseStatus         int
	ResponseHeaders        http.Header
	ResponseBody           []byte
	ResponseBodyTruncated  bool
	ResponseBodyIncomplete bool

	StartedAt time.Time
	Duration  time.Duration
}

type Capture struct {
	ID          string `json:"id"`
	ServiceName string `json:"serviceName"`
	Environment string `json:"environment"`
	Method      string `json:"method"`
	URL         string `json:"url"`
	Path        string `json:"path"`
	RequestID   string `json:"requestId,omitempty"`

	RequestHeaders      map[string][]string `json:"requestHeaders"`
	RequestBody         json.RawMessage     `json:"requestBody,omitempty"`
	RequestBodyOmitted  string              `json:"requestBodyOmitted,omitempty"`
	ResponseStatus      int                 `json:"responseStatus"`
	ResponseHeaders     map[string][]string `json:"responseHeaders"`
	ResponseBody        json.RawMessage     `json:"responseBody,omitempty"`
	ResponseBodyOmitted string              `json:"responseBodyOmitted,omitempty"`

	DurationMs       int64     `json:"durationMs"`
	RedactionVersion string    `json:"redactionVersion"`
	Redacted         bool      `json:"redacted"`
	BodyTruncated    bool      `json:"bodyTruncated"`
	CreatedAt        time.Time `json:"createdAt"`
}

type ListFilter struct {
	ServiceName string
	Environment string
	Method      string
	Path        string
	Status      int
	RequestID   string
	From        time.Time
	To          time.Time

	Limit  int
	Cursor string
}

type Page struct {
	Items      []Capture
	NextCursor string
}

type Store interface {
	Save(ctx context.Context, c Capture) error
}

type Reader interface {
	Get(ctx context.Context, id string) (Capture, error)
	List(ctx context.Context, f ListFilter) (Page, error)
	Delete(ctx context.Context, id string) error
}

func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func IsValidID(id string) bool { return idPattern.MatchString(id) }
