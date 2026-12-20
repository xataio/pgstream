// SPDX-License-Identifier: Apache-2.0

package builder

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xataio/pgstream/pkg/transformers"
)

func TestTransformerBuilder_New(t *testing.T) {
	tests := []struct {
		name    string
		config  *transformers.Config
		wantErr error
	}{
		{
			name: "valid greenmask string transformer",
			config: &transformers.Config{
				Name:       transformers.GreenmaskString,
				Parameters: map[string]any{"max_length": 10},
			},
			wantErr: nil,
		},
		{
			name: "valid email transformer",
			config: &transformers.Config{
				Name:       transformers.Email,
				Parameters: nil,
			},
			wantErr: nil,
		},
		{
			name: "invalid parameter for phone number transformer",
			config: &transformers.Config{
				Name:       transformers.String,
				Parameters: map[string]any{"invalid": "param"},
			},
			wantErr: transformers.ErrUnknownParameter,
		},
		{
			name: "unsupported transformer",
			config: &transformers.Config{
				Name:       "unsupported",
				Parameters: map[string]any{},
			},
			wantErr: transformers.ErrUnsupportedTransformer,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tb := NewTransformerBuilder()
			_, err := tb.New(tt.config)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestTemplateCallsEmail(t *testing.T) {
	tmpl, err := NewTransformerBuilder().New(&transformers.Config{
		Name: transformers.Template,
		Parameters: transformers.ParameterValues{
			"template": `{{ $email := .GetValue -}}
				{{ column_transformer (dict "name" "email"
					"parameters" (dict "replacement_domain" "@foobar.example.invalid")
					"value" $email) }}`,
		},
	})
	require.NoError(t, err)
	defer tmpl.Close()
	got, err := tmpl.Transform(t.Context(), transformers.NewValue("user@example.org", "text", nil))
	require.NoError(t, err)
	require.Regexp(t, `^[^@]+@foobar\.example\.invalid$`, got)
}

func TestTemplateNesting(t *testing.T) {
	const source = `{{ column_transformer (dict "name" "template" "parameters" (dict "template" .GetValue)) }}`
	tmpl, err := NewTransformerBuilder().New(&transformers.Config{
		Name:       transformers.Template,
		Parameters: transformers.ParameterValues{"template": source},
	})
	require.NoError(t, err)
	defer tmpl.Close()
	got, err := tmpl.Transform(t.Context(), transformers.NewValue(`{{ call_transformer (dict "name" "email" "value" "a@b.org") }}`, "text", nil))
	require.NoError(t, err)
	require.Contains(t, got, "@example.com")

	_, err = tmpl.Transform(t.Context(), transformers.NewValue(source, "text", nil))
	require.ErrorContains(t, err, "nesting depth")
}
