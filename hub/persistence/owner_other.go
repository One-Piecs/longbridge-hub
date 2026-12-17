//go:build !linux && !darwin && !windows

package persistence

import (
	"errors"
	"os"
)

func lockOwner(string)(*os.File,error){
	return nil,errors.New("persistent cache ownership is not supported on this OS")
}
