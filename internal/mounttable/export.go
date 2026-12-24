package mounttable

import (
	"context"
	"strings"
	"time"
)

// ShowsExport reports that an NFS mount of exportPath is in the mount table,
// whatever its host and mount point are. An answer that does not come counts as
// no.
func ShowsExport(exportPath string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := Output(ctx)
	return err == nil && listsExport(string(out), exportPath)
}

func listsExport(table, exportPath string) bool {
	if exportPath == "" {
		return false
	}
	for _, line := range strings.Split(table, "\n") {
		if source, _, ok := strings.Cut(line, " on "); ok && strings.HasSuffix(source, ":"+exportPath) {
			return true
		}
	}
	return false
}
