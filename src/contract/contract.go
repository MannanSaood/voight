// Package contract checks documents against the files in contracts/.
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"reflect"
	"regexp"
	"unicode/utf8"

	"github.com/MannanSaood/voight/contracts"
)

// ErrContract means that a document does not have the form its contract gives.
var ErrContract = errors.New("does not match its contract")

// Decode checks a document against a contract, given by its file name, and then
// reads it into v. Numbers of unknown type are kept as written.
func Decode(name string, doc []byte, v any) error {
	if err := Check(contracts.Files, name, doc); err != nil {
		return fmt.Errorf("%w %s: %w", ErrContract, name, err)
	}
	d := json.NewDecoder(bytes.NewReader(doc))
	d.UseNumber()
	return d.Decode(v)
}

// Check knows only the JSON Schema keywords that our contracts use, and fails on
// any other, so that no rule in a contract is silently ignored.
func Check(files fs.FS, name string, doc []byte) error {
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		return err
	}
	return checkRef(files, name, v)
}

func checkRef(files fs.FS, ref string, v any) error {
	b, err := fs.ReadFile(files, ref)
	if err != nil {
		return err
	}
	var schema map[string]any
	if err := json.Unmarshal(b, &schema); err != nil {
		return fmt.Errorf("%s: %w", ref, err)
	}
	return check(files, schema, v)
}

func check(files fs.FS, s map[string]any, v any) error {
	obj, isObj := v.(map[string]any)
	arr, isArr := v.([]any)
	str, isStr := v.(string)
	num, isNum := v.(float64)
	_, isBool := v.(bool)
	props, _ := s["properties"].(map[string]any)

	for keyword, rule := range s {
		switch keyword {
		case "$schema", "title", "description", "then":
		case "$ref":
			if err := checkRef(files, rule.(string), v); err != nil {
				return err
			}
		case "type":
			ok := map[string]bool{
				"object": isObj, "array": isArr, "string": isStr, "number": isNum, "boolean": isBool,
				"integer": isNum && num == math.Trunc(num), "null": v == nil,
			}[rule.(string)]
			if !ok {
				return fmt.Errorf("%v is not of type %v", v, rule)
			}
		case "const":
			if !reflect.DeepEqual(rule, v) {
				return fmt.Errorf("%v is not %v", v, rule)
			}
		case "enum":
			found := false
			for _, e := range rule.([]any) {
				found = found || reflect.DeepEqual(e, v)
			}
			if !found {
				return fmt.Errorf("%v is not one of %v", v, rule)
			}
		case "not":
			if check(files, rule.(map[string]any), v) == nil {
				return fmt.Errorf("%v is not allowed", v)
			}
		case "minLength":
			if isStr && utf8.RuneCountInString(str) < int(rule.(float64)) {
				return fmt.Errorf("%q is too short", str)
			}
		case "minimum":
			if isNum && num < rule.(float64) {
				return fmt.Errorf("%v is below %v", num, rule)
			}
		case "minItems":
			if isArr && len(arr) < int(rule.(float64)) {
				return fmt.Errorf("the list is too short")
			}
		case "pattern":
			re, err := regexp.Compile(rule.(string))
			if err != nil {
				return err
			}
			if isStr && !re.MatchString(str) {
				return fmt.Errorf("%q does not match %s", str, rule)
			}
		case "maxProperties":
			if isObj && len(obj) > int(rule.(float64)) {
				return fmt.Errorf("too many properties")
			}
		case "required":
			for _, k := range rule.([]any) {
				if _, ok := obj[k.(string)]; isObj && !ok {
					return fmt.Errorf("%v is missing", k)
				}
			}
		case "properties":
			for k, sub := range props {
				if x, ok := obj[k]; ok {
					if err := check(files, sub.(map[string]any), x); err != nil {
						return fmt.Errorf("%s: %w", k, err)
					}
				}
			}
		case "additionalProperties":
			for k, x := range obj {
				if _, ok := props[k]; ok {
					continue
				}
				if rule == false {
					return fmt.Errorf("%s is not allowed", k)
				}
				if err := check(files, rule.(map[string]any), x); err != nil {
					return fmt.Errorf("%s: %w", k, err)
				}
			}
		case "items":
			for i, x := range arr {
				if err := check(files, rule.(map[string]any), x); err != nil {
					return fmt.Errorf("[%d]: %w", i, err)
				}
			}
		case "allOf":
			for _, sub := range rule.([]any) {
				if err := check(files, sub.(map[string]any), v); err != nil {
					return err
				}
			}
		case "oneOf":
			matched := 0
			var last error
			for _, sub := range rule.([]any) {
				if err := check(files, sub.(map[string]any), v); err == nil {
					matched++
				} else {
					last = err
				}
			}
			if matched != 1 {
				return fmt.Errorf("matches %d of the allowed forms: %v", matched, last)
			}
		case "if":
			if check(files, rule.(map[string]any), v) == nil {
				if err := check(files, s["then"].(map[string]any), v); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("contract uses keyword %q, which this checker does not know", keyword)
		}
	}
	return nil
}
