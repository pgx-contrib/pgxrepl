package pgxcdc_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxcdc(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxcdc Suite")
}
