//go:build redisoptionsacceptance

package nfs

import (
	"testing"

	"github.com/lelanddutcher/juicemount/internal/redistestfixture"
)

func startBoundRedis(t *testing.T) string { return redistestfixture.Start(t) }
