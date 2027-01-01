// SPDX-License-Identifier: Apache-2.0

package transformers

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMaskingTransformer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		params  ParameterValues
		wantErr error
	}{
		{
			name:    "ok - valid default parameters",
			wantErr: nil,
		},
		{
			name: "ok - valid custom parameters",
			params: ParameterValues{
				"type": "password",
			},
			wantErr: nil,
		},
		{
			name: "error - invalid, custom masking",
			params: ParameterValues{
				"type":         "custom",
				"mask_begin":   "4",
				"unmask_begin": "4",
			},
			wantErr: errMaskUnmaskCannotBeUsedTogether,
		},
		{
			name: "error - invalid param type, custom masking",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": 4,
			},
			wantErr: ErrInvalidParameters,
		},
		{
			name: "error - invalid masking type",
			params: ParameterValues{
				"type": "invalid",
			},
			wantErr: errInvalidMaskingType,
		},
		{
			name: "error - invalid parameter type",
			params: ParameterValues{
				"type": 123,
			},
			wantErr: ErrInvalidParameters,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mt, err := NewMaskingTransformer(tt.params)
			require.ErrorIs(t, err, tt.wantErr)
			if tt.wantErr != nil {
				return
			}
			require.NoError(t, err)
			require.NotNil(t, mt)
		})
	}
}

func TestMaskingTransformer_Transform(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		params  ParameterValues
		input   any
		want    any
		wantErr error
	}{
		{
			name: "ok - password",
			params: ParameterValues{
				"type": "password",
			},
			input:   "aVeryStrongPassword123",
			want:    "************",
			wantErr: nil,
		},
		{
			name: "ok - name",
			params: ParameterValues{
				"type": "name",
			},
			input:   []byte("John Doe"),
			want:    "J**n D**e",
			wantErr: nil,
		},
		{
			name: "ok - address",
			params: ParameterValues{
				"type": "address",
			},
			input:   "123 Main St, Anytown, USA",
			want:    "123 Ma******",
			wantErr: nil,
		},
		{
			name: "ok - email",
			params: ParameterValues{
				"type": "email",
			},
			input:   "john.doe@example.com",
			want:    "joh****e@example.com",
			wantErr: nil,
		},
		{
			name: "ok - mobile",
			params: ParameterValues{
				"type": "mobile",
			},
			input:   "1234567890",
			want:    "1234***890",
			wantErr: nil,
		},
		{
			name: "ok - tel",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "+1-23-456-789",
			want:    "(+1)2345-****",
			wantErr: nil,
		},
		{
			name: "ok - tel with 8 digits",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "2799-3078",
			want:    "2799-****",
			wantErr: nil,
		},
		{
			name: "ok - tel with 9 digits",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "612 345 678",
			want:    "61234****",
			wantErr: nil,
		},
		{
			name: "ok - tel with country code",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "+34 612 345 678",
			want:    "+34612******",
			wantErr: nil,
		},
		{
			name: "ok - tel with extension",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "+1 (415) 555-2671 ext 12",
			want:    "+14155***********",
			wantErr: nil,
		},
		{
			name: "ok - tel shorter than the mask",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "112",
			want:    "***",
			wantErr: nil,
		},
		{
			name: "ok - tel empty",
			params: ParameterValues{
				"type": "tel",
			},
			input:   "",
			want:    "",
			wantErr: nil,
		},
		{
			name: "ok - id",
			params: ParameterValues{
				"type": "id",
			},
			input:   "123456789",
			want:    "123456****",
			wantErr: nil,
		},
		{
			name: "ok - credit_card",
			params: ParameterValues{
				"type": "credit_card",
			},
			input:   "4111-1111-1111-1111",
			want:    "4111-1******11-1111",
			wantErr: nil,
		},
		{
			name: "ok - url",
			params: ParameterValues{
				"type": "url",
			},
			input:   "http://admin:mysecretpassword@localhost:1234/uri",
			want:    "http://admin:xxxxx@localhost:1234/uri",
			wantErr: nil,
		},
		{
			name: "ok - url that cannot be parsed, with credentials",
			params: ParameterValues{
				"type": "url",
			},
			input:   "postgres://admin:pa%ss@localhost/db",
			want:    "***********************************",
			wantErr: nil,
		},
		{
			name: "ok - url with nested scheme, with credentials",
			params: ParameterValues{
				"type": "url",
			},
			input:   "jdbc:postgresql://admin:secret@localhost/db",
			want:    "*******************************************",
			wantErr: nil,
		},
		{
			name: "ok - url without scheme, with credentials",
			params: ParameterValues{
				"type": "url",
			},
			input:   "admin:secret@localhost:5432/db",
			want:    "******************************",
			wantErr: nil,
		},
		{
			name: "ok - url without scheme, password starting with #",
			params: ParameterValues{
				"type": "url",
			},
			input:   "admin:#secret@localhost:5432/db",
			want:    "*******************************",
			wantErr: nil,
		},
		{
			name: "ok - url with nested scheme, without credentials",
			params: ParameterValues{
				"type": "url",
			},
			input:   "jdbc:postgresql://localhost/db",
			want:    "jdbc:postgresql://localhost/db",
			wantErr: nil,
		},
		{
			name: "ok - url with @ in the path",
			params: ParameterValues{
				"type": "url",
			},
			input:   "https://localhost/@admin",
			want:    "https://localhost/@admin",
			wantErr: nil,
		},
		{
			name: "ok - url that cannot be parsed, without credentials",
			params: ParameterValues{
				"type": "url",
			},
			input:   "http://localhost/100%",
			want:    "http://localhost/100%",
			wantErr: nil,
		},
		{
			name: "ok - default",
			params: ParameterValues{
				"type": "default",
			},
			input:   "Sensitive Data",
			want:    "**************",
			wantErr: nil,
		},
		{
			name: "ok - custom masking",
			params: ParameterValues{
				"type": "custom",
			},
			input:   "Sensitive Data",
			want:    "**************",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with mask indexes",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": "4",
				"mask_end":   "400%",
			},
			input:   "Sensitive Data",
			want:    "Sens**********",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with unmask indexes",
			params: ParameterValues{
				"type":         "custom",
				"unmask_begin": "78%",
				"unmask_end":   "-4%",
			},
			input:   "Sensitive Data",
			want:    "Sensitive ****",
			wantErr: nil,
		},
		{
			name: "ok - default with multi-byte characters",
			params: ParameterValues{
				"type": "default",
			},
			input:   "José Müller",
			want:    "***********",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with mask indexes and multi-byte characters",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": "2",
				"mask_end":   "6",
			},
			input:   "東京都渋谷区神南",
			want:    "東京****神南",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with unmask indexes and multi-byte characters",
			params: ParameterValues{
				"type":         "custom",
				"unmask_begin": "50%",
			},
			input:   "ñandúñandú",
			want:    "*****ñandú",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with percentage mask begin and multi-byte characters",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": "50%",
			},
			input:   "東京都渋谷区神南",
			want:    "東京都渋****",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with percentage mask end and multi-byte characters",
			params: ParameterValues{
				"type":     "custom",
				"mask_end": "25%",
			},
			input:   "東京都渋谷区神南",
			want:    "**都渋谷区神南",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with absolute unmask indexes and multi-byte characters",
			params: ParameterValues{
				"type":         "custom",
				"unmask_begin": "1",
				"unmask_end":   "3",
			},
			input:   "ñandú",
			want:    "*an**",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with mask indexes and invalid UTF-8 byte array",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": "2",
			},
			input:   []byte{0xff, 0xfe, 'A', 'B'},
			want:    "\xff\xfe**",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with unmask indexes and invalid UTF-8 byte array",
			params: ParameterValues{
				"type":       "custom",
				"unmask_end": "2",
			},
			input:   []byte{0xff, 0xfe, 'A', 'B'},
			want:    "\xff\xfe**",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with mask indexes and invalid UTF-8 string",
			params: ParameterValues{
				"type":     "custom",
				"mask_end": "3",
			},
			input:   "caf\xe9 cr\xe8me",
			want:    "***\xe9 cr\xe8me",
			wantErr: nil,
		},
		{
			name: "ok - custom masking with an invalid byte between multi-byte characters",
			params: ParameterValues{
				"type":       "custom",
				"mask_begin": "2",
			},
			input:   "東\xff京",
			want:    "東\xff*",
			wantErr: nil,
		},
		{
			name: "error - invalid input type",
			params: ParameterValues{
				"type": "default",
			},
			input:   123,
			want:    nil,
			wantErr: ErrUnsupportedValueType,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mt, err := NewMaskingTransformer(tt.params)
			require.NoError(t, err)
			got, err := mt.Transform(context.Background(), Value{TransformValue: tt.input})
			require.ErrorIs(t, err, tt.wantErr)
			if tt.wantErr != nil {
				return
			}
			require.Equal(t, tt.want, got)
		})
	}
}

func TestMaskingTransformer_Uniqueness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		params ParameterValues
	}{
		{
			name:   "default masks the whole value",
			params: ParameterValues{},
		},
		{
			name:   "id keeps a 6 character prefix",
			params: ParameterValues{"type": "id"},
		},
		{
			name:   "credit_card keeps a 6 character prefix",
			params: ParameterValues{"type": "credit_card"},
		},
		{
			name:   "custom mask range",
			params: ParameterValues{"type": "custom", "mask_begin": "2", "mask_end": "6"},
		},
		{
			name:   "custom mask range mixing an absolute and a percentage bound",
			params: ParameterValues{"type": "custom", "mask_begin": "50", "mask_end": "50%"},
		},
		{
			name:   "custom unmask range leaving a masked prefix",
			params: ParameterValues{"type": "custom", "unmask_begin": "4"},
		},
		{
			name:   "custom unmask range leaving a masked suffix",
			params: ParameterValues{"type": "custom", "unmask_end": "4"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transformer, err := NewMaskingTransformer(tt.params)
			require.NoError(t, err)
			require.Equal(t, UniquenessLossy, transformer.Uniqueness())
		})
	}
}

func TestMaskingTransformer_rejectsMaskCoveringNoCharacters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		params ParameterValues
	}{
		{
			name:   "mask range of zero characters",
			params: ParameterValues{"type": "custom", "mask_begin": "3", "mask_end": "3"},
		},
		{
			name:   "mask range of zero characters, percentages",
			params: ParameterValues{"type": "custom", "mask_begin": "50%", "mask_end": "50%"},
		},
		{
			name:   "unmask range covering the whole value",
			params: ParameterValues{"type": "custom", "unmask_begin": "0", "unmask_end": "100%"},
		},
		{
			name:   "unmask range covering the whole value by default",
			params: ParameterValues{"type": "custom", "unmask_begin": "0"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			transformer, err := NewMaskingTransformer(tt.params)
			require.ErrorIs(t, err, errMaskCoversNoCharacters)
			require.Nil(t, transformer)
		})
	}
}
