package strictjson

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

func checkKeys(v any, out any) error { return keys(v, reflect.TypeOf(out), "") }
func keys(v any, t reflect.Type, path string) error {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == reflect.TypeOf(json.RawMessage{}) {
		return nil
	}
	switch t.Kind() {
	case reflect.Struct:
		obj, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		fields := map[string]reflect.Type{}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if name != "" && name != "-" {
				fields[name] = f.Type
			}
		}
		// Source order is not available here. Sort errors for deterministic output.
		names := make([]string, 0, len(obj))
		for name := range obj {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			ft, ok := fields[name]
			if !ok {
				return fmt.Errorf("unknown field %s/%s", path, name)
			}
			if err := keys(obj[name], ft, path+"/"+name); err != nil {
				return err
			}
		}
	case reflect.Slice:
		xs, ok := v.([]any)
		if !ok {
			return nil
		}
		for i, x := range xs {
			if err := keys(x, t.Elem(), fmt.Sprintf("%s/%d", path, i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		obj, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		names := make([]string, 0, len(obj))
		for name := range obj {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if err := keys(obj[name], t.Elem(), path+"/"+name); err != nil {
				return err
			}
		}
	}
	return nil
}
