//go:build wasip1

// Command transform is an example module for kafko --transform. It drops test
// orders, hides email addresses and marks the records it changed.
//
//	GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o transform.wasm ./examples/transform
//	kafko consume -t orders --from-beginning --transform transform.wasm
package main

import "encoding/json"

func transform(r *Record) Action {
	// RawMessage leaves the other values alone, so large numbers keep every
	// digit. The fields end up in alphabetical order.
	var order map[string]json.RawMessage
	if json.Unmarshal(r.Value, &order) != nil || order == nil {
		return Keep // not a JSON object
	}
	if string(order["test"]) == "true" {
		return Drop
	}
	if _, ok := order["email"]; !ok {
		return Keep
	}
	order["email"] = json.RawMessage(`"***"`)
	value, err := json.Marshal(order)
	if err != nil {
		panic(err) // stops kafko before the record is written or committed
	}
	r.Value = value
	r.Headers = append(r.Headers, Header{Key: "masked", Value: []byte("email")})
	return Replace
}
