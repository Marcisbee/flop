package storage

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/marcisbee/flop/internal/schema"
)

func TestDeserializeMetaRejectsInvalidPayloadLengths(t *testing.T) {
	tests := []struct {
		name       string
		payloadLen uint32
		fileLen    int
	}{
		{name: "wrapping length", payloadLen: ^uint32(0), fileLen: 14},
		{name: "truncated payload", payloadLen: 1, fileLen: 14},
		{name: "trailing data", payloadLen: 0, fileLen: 15},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := make([]byte, tt.fileLen)
			copy(data[:4], schema.MetaFileMagic[:])
			binary.LittleEndian.PutUint16(data[4:6], metaVersion)
			binary.LittleEndian.PutUint32(data[6:10], tt.payloadLen)

			assertMetaDecodeErrorWithoutPanic(t, data)
		})
	}
}

func TestSerializeDeserializeMetaRoundTrip(t *testing.T) {
	want := CreateEmptyMeta()
	encoded, err := SerializeMeta(want)
	if err != nil {
		t.Fatalf("serialize meta: %v", err)
	}

	got, err := DeserializeMeta(encoded)
	if err != nil {
		t.Fatalf("deserialize meta: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip mismatch: got=%#v want=%#v", got, want)
	}
}

func assertMetaDecodeErrorWithoutPanic(t *testing.T, data []byte) {
	t.Helper()
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("DeserializeMeta panicked: %v", recovered)
		}
	}()

	if _, err := DeserializeMeta(data); err == nil {
		t.Fatal("expected invalid metadata length to return an error")
	}
}
