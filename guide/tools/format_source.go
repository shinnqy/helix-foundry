// format_source strips imports left unused after replacing future-chapter Go
// functions with starter stubs, then runs go/format. Completed chapter files
// keep their exact upstream bytes untouched.
package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path"
	"strconv"
	"strings"
)

func formatDraft(name string) error {
	source, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, source, parser.ParseComments)
	if err != nil {
		return err
	}

	referenced := make(map[string]bool)
	ast.Inspect(file, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if qualifier, ok := sel.X.(*ast.Ident); ok {
				referenced[qualifier.Name] = true
			}
		}
		return true
	})

	// Remove unused imports backwards so token offsets stay valid.
	for i := len(file.Decls) - 1; i >= 0; i-- {
		decl, ok := file.Decls[i].(*ast.GenDecl)
		if !ok || decl.Tok != token.IMPORT {
			continue
		}
		for j := len(decl.Specs) - 1; j >= 0; j-- {
			spec := decl.Specs[j].(*ast.ImportSpec)
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			qualifier := importQualifier(importPath, spec.Name)
			if qualifier == "_" || qualifier == "." || referenced[qualifier] || referenced[strings.TrimPrefix(qualifier, "go-")] {
				continue
			}

			start := fset.Position(spec.Pos()).Offset
			if !decl.Lparen.IsValid() {
				start = fset.Position(decl.Pos()).Offset
			}
			start = bytes.LastIndexByte(source[:start], '\n') + 1
			end := fset.Position(spec.End()).Offset
			if next := bytes.IndexByte(source[end:], '\n'); next >= 0 {
				end += next + 1
			} else {
				end = len(source)
			}
			source = append(source[:start], source[end:]...)
		}
	}
	formatted, err := format.Source(source)
	if err != nil {
		return err
	}
	return os.WriteFile(name, formatted, 0o600)
}

func importQualifier(importPath string, alias *ast.Ident) string {
	if alias != nil {
		return alias.Name
	}
	base := path.Base(importPath)
	if len(base) >= 2 && base[0] == 'v' {
		allDigits := true
		for i := 1; i < len(base); i++ {
			if base[i] < '0' || base[i] > '9' {
				allDigits = false
				break
			}
		}
		if allDigits {
			return path.Base(path.Dir(importPath))
		}
	}
	return base
}

func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "--" {
		args = args[1:]
	}
	for _, name := range args {
		if err := formatDraft(name); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
			os.Exit(1)
		}
	}
}
