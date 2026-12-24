package images

// Label is how a picture relates to a statement: it proves it, disproves it, or does not show enough to tell.
type Label string

const (
	Entailment    Label = "entailment"
	Contradiction Label = "contradiction"
	Neutral       Label = "neutral"
	Unreadable    Label = "unreadable"
)

const (
	partTypeText  = "text"
	partTypeImage = "image_url"
	roleUser      = "user"
)
