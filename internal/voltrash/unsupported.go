//go:build !linux && !darwin && !windows

package voltrash

import (
	"context"
	"errors"
)

// The vendored JuiceFS metadata client does not build on this system.

type View struct{}

func OpenView(string) (*View, error) { return nil, errors.ErrUnsupported }

func (v *View) Close() error                                     { return nil }
func (v *View) List(context.Context, Query) (*Page, error)       { return nil, errors.ErrUnsupported }
func (v *View) Get(context.Context, ID) (Entry, error)           { return Entry{}, errors.ErrUnsupported }
func (v *View) Home(context.Context, uint64) (Home, error)       { return Home{}, errors.ErrUnsupported }
func (v *View) Select(context.Context, []ID) (*Selection, error) { return nil, errors.ErrUnsupported }
func (v *View) Where(context.Context, uint64) (string, string, error) {
	return "", "", errors.ErrUnsupported
}
func (v *View) FilesOf(context.Context, map[uint64]bool, int) ([]string, int, error) {
	return nil, 0, errors.ErrUnsupported
}

func (v *View) HasHistory(context.Context) (bool, error)          { return false, errors.ErrUnsupported }
func (v *View) HistoryTop(context.Context) ([]HistoryDir, error)  { return nil, errors.ErrUnsupported }
func (v *View) HistoryGone(context.Context) ([]HistoryDir, error) { return nil, errors.ErrUnsupported }
func (v *View) HistoryFolder(context.Context, uint64, *HistoryRules) (*HistoryListing, error) {
	return nil, errors.ErrUnsupported
}
func (v *View) HistoryVersions(context.Context, uint64, string, *HistoryRules) (*FileHistory, error) {
	return nil, errors.ErrUnsupported
}

func (v *View) LostVersions(context.Context, HistoryRules, int, bool, func(*Entry) bool) (int, error) {
	return 0, errors.ErrUnsupported
}
func (s *Selection) In(*Entry) bool { return false }
func (v *View) Diff(context.Context, string, string, DiffLimits) (*Diff, error) {
	return nil, errors.ErrUnsupported
}

func perform(context.Context, *Request, func(int)) *Reply {
	return &Reply{Err: asError(errors.ErrUnsupported)}
}
