//go:build !hub_native_sdk

package longbridge

import (
 "context"
 "net/http"
 "github.com/longbridge/openapi-go/quote"
)

const isolatedSDKAvailable=false
func openIsolatedQuote(context.Context,IsolatedOptions,*http.Client)(*quote.QuoteContext,error){
 return nil,ErrIsolatedSDKUnavailable
}
