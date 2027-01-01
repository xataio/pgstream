// SPDX-License-Identifier: Apache-2.0

// Package template builds the text/template instances used by the
// transformers that accept user provided templates. The greenmask toolkit
// function map they rely on closes over state that is not safe for concurrent
// use (a shared *rand.Rand behind randomInt/randomString/noiseInt/..., and a
// pgtype.Map behind tsModify/noiseDatePgInterval), so a single template cannot
// be executed by several snapshot workers at once. Templates are pooled
// instead: each execution gets an instance with function map state of its own.
package template

import (
	"io"
	"maps"
	texttemplate "text/template"

	"github.com/Masterminds/sprig/v3"
	greenmasktoolkit "github.com/eminano/greenmask/pkg/toolkit"
	"github.com/xataio/pgstream/pkg/transformers/internal/pool"
)

// Template is a text/template with the greenmask toolkit and sprig function
// maps available to it, safe for concurrent execution.
type Template struct {
	pool *pool.Pool[*instance]
}

type instance struct {
	tmpl    *texttemplate.Template
	session Session
}

// Session exposes execution data to functions on one pooled template.
type Session struct {
	Data any
}

// New parses text into a template named name. Parse errors are reported here
// rather than on first execution.
func New(name, text string) (*Template, error) {
	return NewWithFuncs(name, text)
}

// NewWithFuncs binds additional functions to each template's own session.
func NewWithFuncs(name, text string, funcs ...func(*Session) texttemplate.FuncMap) (*Template, error) {
	p, err := pool.New(func() (*instance, error) {
		i := &instance{}
		tmpl := texttemplate.New(name).Funcs(funcMap())
		for _, bind := range funcs {
			tmpl.Funcs(bind(&i.session))
		}
		parsed, err := tmpl.Parse(text)
		if err != nil {
			return nil, err
		}
		i.tmpl = parsed
		return i, nil
	})
	if err != nil {
		return nil, err
	}
	return &Template{pool: p}, nil
}

// Execute applies the template to data, writing the output to w. It can be
// called concurrently.
func (t *Template) Execute(w io.Writer, data any) error {
	return t.ExecuteWithSession(w, data, nil)
}

// ExecuteWithSession makes sessionData available only during this execution.
func (t *Template) ExecuteWithSession(w io.Writer, data, sessionData any) error {
	i, err := t.pool.Acquire()
	if err != nil {
		return err
	}
	defer func() {
		i.session.Data = nil
		t.pool.Release(i)
	}()
	i.session.Data = sessionData
	return i.tmpl.Execute(w, data)
}

// funcMap returns a function map for exclusive use by a single template
// instance. Sprig is applied last, so its functions win over the greenmask
// ones with the same name.
func funcMap() texttemplate.FuncMap {
	fm := greenmasktoolkit.FuncMap()
	maps.Copy(fm, sprig.FuncMap())
	return fm
}
