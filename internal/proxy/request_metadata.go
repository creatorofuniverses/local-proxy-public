package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
)

const (
	requestMetadataVersion int16 = 1
	maxMetadataStringBytes       = 256
	maxProviderOnlyEntries       = 32
)

type requestMetadata struct {
	Version                     int16
	Complete                    bool
	Model                       string
	Stream                      bool
	CoreTruncated               bool
	ModelBase                   *string
	ReasoningEffort             *string
	MaxTokens                   *int64
	ProviderOnly                []string
	ProviderAllowFallbacks      *bool
	ModelProvider               *string
	ModelProviderAllowFallbacks *bool
}

func extractRequestMetadata(raw []byte) requestMetadata {
	return extractRequestMetadataForProvider(raw, "")
}

func extractRequestMetadataForProvider(raw []byte, providerName string) requestMetadata {
	m := requestMetadata{Version: requestMetadataVersion}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return m
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return m
	}

	var foundModel, foundStream bool
	metadataValid := true
	fail := func() requestMetadata {
		m.CoreTruncated = !(foundModel && foundStream)
		return m
	}

	for dec.More() {
		keyToken, err := dec.Token()
		if err != nil {
			return fail()
		}
		key, ok := keyToken.(string)
		if !ok {
			return fail()
		}
		switch key {
		case "model":
			var value string
			if err := dec.Decode(&value); err != nil {
				return fail()
			}
			m.Model = value
			foundModel = true
			if len(value) > maxMetadataStringBytes {
				metadataValid = false
				continue
			}
			base, provider, allowFallbacks, valid := splitModelRouteChecked(value)
			if !valid {
				metadataValid = false
				continue
			}
			m.ModelBase = strptr(base)
			m.ModelProvider = provider
			m.ModelProviderAllowFallbacks = allowFallbacks
		case "stream":
			if err := dec.Decode(&m.Stream); err != nil {
				return fail()
			}
			foundStream = true
		case "max_tokens":
			var number json.Number
			if err := dec.Decode(&number); err != nil {
				return fail()
			}
			value, err := strconv.ParseInt(number.String(), 10, 64)
			if err != nil {
				return fail()
			}
			m.MaxTokens = &value
		case "reasoning":
			effort, err := decodeReasoning(dec)
			if err != nil {
				return fail()
			}
			m.ReasoningEffort = effort
		case "reasoning_effort":
			effort, err := decodeBoundedString(dec)
			if err != nil {
				return fail()
			}
			m.ReasoningEffort = strptr(effort)
		case "provider":
			only, allowFallbacks, err := decodeProviderControls(dec)
			if err != nil {
				return fail()
			}
			m.ProviderOnly = only
			m.ProviderAllowFallbacks = allowFallbacks
		case "metadata":
			if providerName != "alltokens" {
				if err := skipJSONValue(dec); err != nil {
					return fail()
				}
				continue
			}
			only, allowFallbacks, err := decodeAllTokensMetadata(dec)
			if err != nil {
				return fail()
			}
			m.ProviderOnly = only
			m.ProviderAllowFallbacks = allowFallbacks
		default:
			if err := skipJSONValue(dec); err != nil {
				return fail()
			}
		}
	}
	if tok, err = dec.Token(); err != nil {
		return fail()
	}
	if d, ok := tok.(json.Delim); !ok || d != '}' {
		return fail()
	}
	if dec.More() {
		return fail()
	}
	m.Complete = metadataValid
	return m
}

func decodeAllTokensMetadata(dec *json.Decoder) ([]string, *bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if tok == nil {
		return nil, nil, nil
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, nil, errors.New("AllTokens metadata is not an object")
	}
	var only []string
	var allowFallbacks *bool
	for dec.More() {
		keyToken, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, nil, errors.New("AllTokens metadata key is not a string")
		}
		if key == "provider_policy" {
			only, allowFallbacks, err = decodeProviderControls(dec)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		if err := skipJSONValue(dec); err != nil {
			return nil, nil, err
		}
	}
	tok, err = dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if close, ok := tok.(json.Delim); !ok || close != '}' {
		return nil, nil, errors.New("AllTokens metadata object did not close")
	}
	return only, allowFallbacks, nil
}

func decodeReasoning(dec *json.Decoder) (*string, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		return nil, nil
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, errors.New("reasoning is not an object")
	}
	var effort *string
	for dec.More() {
		keyToken, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, errors.New("reasoning key is not a string")
		}
		if key == "effort" {
			value, err := decodeBoundedString(dec)
			if err != nil {
				return nil, err
			}
			effort = strptr(value)
			continue
		}
		if err := skipJSONValue(dec); err != nil {
			return nil, err
		}
	}
	tok, err = dec.Token()
	if err != nil {
		return nil, err
	}
	if close, ok := tok.(json.Delim); !ok || close != '}' {
		return nil, errors.New("reasoning object did not close")
	}
	return effort, nil
}

func decodeProviderControls(dec *json.Decoder) ([]string, *bool, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if tok == nil {
		return nil, nil, nil
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '{' {
		return nil, nil, errors.New("provider is not an object")
	}
	var only []string
	var allowFallbacks *bool
	for dec.More() {
		keyToken, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, nil, errors.New("provider key is not a string")
		}
		switch key {
		case "only":
			only, err = decodeProviderOnly(dec)
			if err != nil {
				return nil, nil, err
			}
		case "allow_fallbacks":
			var value bool
			if err := dec.Decode(&value); err != nil {
				return nil, nil, err
			}
			allowFallbacks = &value
		default:
			if err := skipJSONValue(dec); err != nil {
				return nil, nil, err
			}
		}
	}
	tok, err = dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if close, ok := tok.(json.Delim); !ok || close != '}' {
		return nil, nil, errors.New("provider object did not close")
	}
	return only, allowFallbacks, nil
}

func decodeProviderOnly(dec *json.Decoder) ([]string, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		return nil, nil
	}
	d, ok := tok.(json.Delim)
	if !ok || d != '[' {
		return nil, errors.New("provider.only is not an array")
	}
	only := make([]string, 0)
	for dec.More() {
		if len(only) == maxProviderOnlyEntries {
			return nil, errors.New("provider.only has too many entries")
		}
		value, err := decodeBoundedString(dec)
		if err != nil {
			return nil, err
		}
		only = append(only, value)
	}
	tok, err = dec.Token()
	if err != nil {
		return nil, err
	}
	if close, ok := tok.(json.Delim); !ok || close != ']' {
		return nil, errors.New("provider.only array did not close")
	}
	return only, nil
}

func decodeBoundedString(dec *json.Decoder) (string, error) {
	var value string
	if err := dec.Decode(&value); err != nil {
		return "", err
	}
	if len(value) > maxMetadataStringBytes {
		return "", errors.New("metadata string exceeds limit")
	}
	return value, nil
}

func splitModelRoute(raw string) (base string, provider *string, allowFallbacks *bool) {
	base, provider, allowFallbacks, valid := splitModelRouteChecked(raw)
	if !valid {
		return raw, nil, nil
	}
	return base, provider, allowFallbacks
}

func splitModelRouteChecked(raw string) (base string, provider *string, allowFallbacks *bool, valid bool) {
	at := strings.LastIndexByte(raw, '@')
	if at <= 0 || at == len(raw)-1 {
		return raw, nil, nil, true
	}
	values, err := url.ParseQuery(raw[at+1:])
	if err != nil {
		return raw, nil, nil, false
	}
	_, hasProvider := values["provider"]
	_, hasFallbacks := values["allow_fallbacks"]
	if !hasProvider && !hasFallbacks {
		return raw, nil, nil, true
	}
	base = raw[:at]
	if len(base) > maxMetadataStringBytes {
		return raw, nil, nil, false
	}
	if hasProvider {
		value := values.Get("provider")
		if len(value) > maxMetadataStringBytes {
			return raw, nil, nil, false
		}
		provider = &value
	}
	if hasFallbacks {
		value, err := strconv.ParseBool(values.Get("allow_fallbacks"))
		if err != nil {
			return raw, nil, nil, false
		}
		allowFallbacks = &value
	}
	return base, provider, allowFallbacks, true
}

func strptr(value string) *string { return &value }
