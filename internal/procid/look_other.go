//go:build !darwin

package procid

import "errors"

func look(int) (state, error) { return state{}, errors.New("processes are only known on macOS") }
