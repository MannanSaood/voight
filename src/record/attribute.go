package record

// AttributeName is the resource attribute that carries Resource.Key. It is the
// platform's own name: see design/telemetry-attributes.md.
const AttributeName = "orchestration.resource.key"

// Attribute is one attribute in the JSON form of OTLP.
type Attribute struct {
	Key   string         `json:"key"`
	Value AttributeValue `json:"value"`
}

// AttributeValue is a string value in the JSON form of OTLP.
type AttributeValue struct {
	StringValue string `json:"stringValue"`
}

// Attribute returns the one attribute that telemetry about this resource must
// carry for a record to be matched to it.
func (r Resource) Attribute() Attribute {
	return Attribute{Key: AttributeName, Value: AttributeValue{StringValue: r.Key()}}
}
