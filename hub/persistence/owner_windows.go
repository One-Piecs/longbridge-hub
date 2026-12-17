//go:build windows

package persistence

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

func lockOwner(path string)(*os.File,error){
	f,err:=os.OpenFile(path,os.O_CREATE|os.O_RDWR,0600)
	if err!=nil{return nil,err}
	var offset windows.Overlapped
	err=windows.LockFileEx(windows.Handle(f.Fd()),windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,0,1,0,&offset)
	if err!=nil{_ = f.Close();return nil,fmt.Errorf("candle cache owner unavailable: %w",err)}
	return f,nil
}
