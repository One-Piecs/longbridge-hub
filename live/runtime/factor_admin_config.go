package runtime

import (
	"fmt"

	"github.com/One-Piecs/longbridge-hub/v3/historyapi"
)

func readFactorAdminConfig(getenv func(string)string,readerToken string)(string,error){
	permit,token:=getenv("LB_HUB_FACTOR_IMPORT_ALLOWED"),getenv("LB_HUB_FACTOR_ADMIN_TOKEN")
	switch permit{
	case "","0":
		if token!=""{return "",fmt.Errorf("factor admin token requires LB_HUB_FACTOR_IMPORT_ALLOWED=1")}
		return "",nil
	case "1":
		if !historyapi.ValidFactorAdminToken(token,readerToken){return "",fmt.Errorf("require distinct LB_HUB_FACTOR_ADMIN_TOKEN (32..256 printable non-space ASCII bytes)")}
		return token,nil
	default:return "",fmt.Errorf("LB_HUB_FACTOR_IMPORT_ALLOWED must be 0 or 1")
	}
}
