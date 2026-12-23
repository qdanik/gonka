package modalities

// The kinds of content a model takes or gives, as the model list names them.
const (
	Text  = "text"
	Image = "image"
	Video = "video"
)

// Policy is whether a model's requests may carry one kind of media, or ask for it.
type Policy string

const (
	Allow  Policy = "allow"
	Reject Policy = "reject"
)

// The type a content part of a message names itself by.
const (
	partTypeImage = "image_url"
	partTypeVideo = "video_url"
)
