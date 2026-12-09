package runtime

import (
	"errors"
	"fmt"
	"testing"
	"context"

	"github.com/One-Piecs/longbridge-hub/v3/hub"
	protocol "github.com/longbridge/openapi-protocol/go"
)
func TestPermissionProbeErrorClassification(t *testing.T){
	for _,tc:=range []struct{code uint64;want error}{
		{301603,hub.ErrQuoteSymbolNotFound},
		{301604,hub.ErrQuotePermissionDenied},
	}{
		e:=fmt.Errorf("wrapped: %w",&protocol.LBError{Code:tc.code,Message:"secret"})
		if !errors.Is(classifyPermissionProbeError(e),tc.want){t.Fatal(tc.code)}
	}
	for _,code:=range []uint64{301601,301606,301607,0}{
		e:=&protocol.LBError{Code:code,Message:"permission denied"}
		if classifyPermissionProbeError(e)!=e{t.Fatal("non-permission response misclassified",code)}
	}
	if classifyPermissionProbeError(nil)!=nil{t.Fatal("nil changed")}
	p:=&provider{}
	if p.SupportsQuoteProbe(){t.Fatal("unsupported transport")}
	if _,e:=p.ProbeQuote(context.Background(),"AAPL.US");!errors.Is(e,hub.ErrUnsupported){t.Fatal(e)}
}
