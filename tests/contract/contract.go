// Package contract checks documents against the files in contracts/, by path. It
// is for tests only.
package contract

import (
	"os"
	"path/filepath"

	"github.com/MannanSaood/voight/src/contract"
)

// Matches checks a document against a contract file.
func Matches(path string, doc []byte) error {
	return contract.Check(os.DirFS(filepath.Dir(path)), filepath.Base(path), doc)
}
