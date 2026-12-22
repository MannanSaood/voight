// Package contract checks documents against the files in contracts/. It is for
// tests only.
package contract

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"unicode/utf8"
)

// Matches checks a document against a contract file, given by its path. It
// knows only the JSON Schema keywords that our contracts use, and fails on any
// other, so that no rule in a contract is silently ignored.
func Matches(path string, doc []byte) error {
	var v any
	if err := json.Unmarshal(doc, &v); err != nil {
		return err
	}
	return checkRef(filepath.Dir(path), filepath.Base(path), v)
}

func checkRef(dir, ref string, v any) error {
	b, err := os.ReadFile(filepath.Join(dir, ref))
	if err != nil {
		return err
	}
	var schema map[string]any
	if err := json.Unmarshal(b, &schema); err != nil {
		return fmt.Errorf("%s: %w", ref, err)
	}
	return check(dir, schema, v)
}

func check(dir string, s map[string]any, v any) error {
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
			if err := checkRef(dir, rule.(string), v); err != nil {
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
			if check(dir, rule.(map[string]any), v) == nil {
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
					if err := check(dir, sub.(map[string]any), x); err != nil {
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
				if err := check(dir, rule.(map[string]any), x); err != nil {
					return fmt.Errorf("%s: %w", k, err)
				}
			}
		case "items":
			for i, x := range arr {
				if err := check(dir, rule.(map[string]any), x); err != nil {
					return fmt.Errorf("[%d]: %w", i, err)
				}
			}
		case "allOf":
			for _, sub := range rule.([]any) {
				if err := check(dir, sub.(map[string]any), v); err != nil {
					return err
				}
			}
		case "oneOf":
			matched := 0
			var last error
			for _, sub := range rule.([]any) {
				if err := check(dir, sub.(map[string]any), v); err == nil {
					matched++
				} else {
					last = err
				}
			}
			if matched != 1 {
				return fmt.Errorf("matches %d of the allowed forms: %v", matched, last)
			}
		case "if":
			if check(dir, rule.(map[string]any), v) == nil {
				if err := check(dir, s["then"].(map[string]any), v); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("contract uses keyword %q, which this checker does not know", keyword)
		}
	}
	return nil
}
