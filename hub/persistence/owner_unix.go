//go:build linux || darwin

package persistence

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// Never unlink the lock file: another process could otherwise lock a new inode
// while the first process still owns the old one. OS close/crash releases it.
func lockOwner(path string)(*os.File,error){
	f,err:=os.OpenFile(path,os.O_CREATE|os.O_RDWR,0600)
	if err!=nil{return nil,err}
	if err=unix.Flock(int(f.Fd()),unix.LOCK_EX|unix.LOCK_NB);err!=nil{
		_ = f.Close()
		return nil,fmt.Errorf("candle cache owner unavailable: %w",err)
	}
	return f,nil
}
