type blockJSON struct {
	Type       BlockType       `json:"type"`
	Text       string          `json:"text,omitempty"`
	TextSig    string          `json:"text_signature,omitempty"`
	Thinking   string          `json:"thinking,omitempty"`
	ThinkSig   string          `json:"thinking_signature,omitempty"`
	Redacted   bool            `json:"redacted,omitempty"`
	Data       string          `json:"data,omitempty"`
	MIMEType   string          `json:"mime_type,omitempty"`
	ID         string          `json:"id,omitempty"`
	Name       string          `json:"name,omitempty"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
	ArgsError  string          `json:"arguments_error,omitempty"`
	ThoughtSig string          `json:"thought_signature,omitempty"`
}

func MarshalBlock(b Block) ([]byte, error)
func UnmarshalBlock(data []byte) (Block, error)

func MarshalMessage(m Message) ([]byte, error)
func UnmarshalMessage(data []byte) (Message, error)