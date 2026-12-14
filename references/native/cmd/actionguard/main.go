// Command actionguard compiles contracts to canonical IR on stdout.
package main

import (
	"actionguard.dev/actionguard/compiler"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
func run(args []string, out, errout io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(errout, "usage: actionguard CONTRACT.json")
		return 2
	}
	f, e := os.Open(args[0])
	if e != nil {
		fmt.Fprintln(errout, e)
		return 2
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if e != nil {
		fmt.Fprintln(errout, e)
		return 2
	}
	p, d := compiler.Compile(b)
	if len(d) > 0 {
		_ = json.NewEncoder(errout).Encode(d)
		return 1
	}
	if _, e = out.Write(append(p.Canonical(), '\n')); e != nil {
		fmt.Fprintln(errout, e)
		return 2
	}
	fmt.Fprintln(errout, p.Hash())
	return 0
}
