// Copyright 2024 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package openai

import (
	"context"
	"fmt"

	oai "github.com/sashabaranov/go-openai"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/llm"
)

const (
	oepFieldTextMapping = "text_mapping"
	oepFieldDims        = "dimensions"
)

func init() {
	service.MustRegisterProcessor(
		"openai_embeddings",
		embeddingProcessorConfig(),
		makeEmbeddingsProcessor,
	)
}

func embeddingProcessorConfig() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("AI").
		Summary("Generates vector embeddings to represent input text, using the OpenAI API.").
		Description(`
This processor sends text strings to the OpenAI API, which generates vector embeddings. By default, the processor submits the entire payload of each message as a string, unless you use the `+"`"+oepFieldTextMapping+"`"+` configuration field to customize it.

To learn more about vector embeddings, see the https://platform.openai.com/docs/guides/embeddings[OpenAI API documentation^].`).
		Version("4.32.0").
		Fields(
			baseConfigFieldsWithModels(
				"text-embedding-3-large",
				"text-embedding-3-small",
				"text-embedding-ada-002",
			)...,
		).
		Fields(
			llm.EmbeddingTextMappingField(oepFieldTextMapping).
				Optional(),
			service.NewIntField(oepFieldDims).
				Description("The number of dimensions the resulting output embeddings should have. Only supported in `text-embedding-3` and later models.").Version("4.34.0").
				ShortDescription("The number of dimensions for output embeddings. Only supported in text-embedding-3 and later.").
				Optional(),
		).
		Example(
			"Store embedding vectors in Pinecone",
			"Computes embeddings for some generated data and stores them in xref:components:outputs/pinecone.adoc[Pinecone].",
			`input:
  generate:
    interval: 1s
    mapping: |
      root = {"text": fake("paragraph")}
pipeline:
  processors:
  - openai_embeddings:
      model: text-embedding-3-large
      api_key: "${OPENAI_API_KEY}"
      text_mapping: "root = this.text"
output:
  pinecone:
    host: "${PINECONE_HOST}"
    api_key: "${PINECONE_API_KEY}"
    id: "root = uuid_v4()"
    vector_mapping: "root = this"`).
		Example(
			"Store embedding vectors in CyborgDB",
			"Computes embeddings for some generated data and stores them in xref:components:outputs/cyborgdb.adoc[CyborgDB].",
			`input:
  generate:
    interval: 1s
    mapping: |
      root = {"text": fake("paragraph")}
pipeline:
  processors:
  - openai_embeddings:
      model: text-embedding-3-large
      api_key: "${OPENAI_API_KEY}"
      text_mapping: "root = this.text"
output:
  cyborgdb:
    host: "${CYBORGDB_HOST}"
    api_key: "${CYBORGDB_API_KEY}"
    index_key: "${CYBORGDB_INDEX_KEY}"
    index_name: "my_encrypted_index"
    operation: "upsert"
    id: "root = uuid_v4()"
    vector_mapping: "root = this"`).
		Example(
			"Use an OpenAI-compatible embeddings service",
			"Computes embeddings with the https://assetfeed.com/models/embeddings?utm_source=redpanda-data-connect&utm_medium=integration[AssetFeed embeddings model^], which exposes an OpenAI-compatible endpoint, by setting `"+opFieldServerAddress+"`. The `"+oepFieldDims+"` field selects 1024, 512 or 256 dimensions. Create an API key at https://assetfeed.com/api-keys?utm_source=redpanda-data-connect&utm_medium=integration[assetfeed.com/api-keys^].",
			`pipeline:
  processors:
  - openai_embeddings:
      server_address: https://api.assetfeed.com/api/v1/models
      model: assetfeed/assetfeed-embed-v1
      api_key: "${ASSETFEED_API_KEY}"
      dimensions: 512
      text_mapping: "root = this.text"`)
}

func makeEmbeddingsProcessor(conf *service.ParsedConfig, _ *service.Resources) (service.Processor, error) {
	b, err := newBaseProcessor(conf)
	if err != nil {
		return nil, err
	}
	var t *bloblang.Executor
	if conf.Contains(oepFieldTextMapping) {
		t, err = conf.FieldBloblang(oepFieldTextMapping)
		if err != nil {
			return nil, err
		}
	}
	var dims *int
	if conf.Contains(oepFieldDims) {
		v, err := conf.FieldInt(oepFieldDims)
		if err != nil {
			return nil, err
		}
		dims = &v
	}
	return &embeddingsProcessor{b, t, dims}, nil
}

type embeddingsProcessor struct {
	*baseProcessor

	text       *bloblang.Executor
	dimensions *int
}

func (p *embeddingsProcessor) Process(ctx context.Context, msg *service.Message) (service.MessageBatch, error) {
	var body oai.EmbeddingRequestStrings
	body.Model = oai.EmbeddingModel(p.model)
	if p.dimensions != nil {
		body.Dimensions = *p.dimensions
	}
	if p.text != nil {
		s, err := msg.BloblangQuery(p.text)
		if err != nil {
			return nil, fmt.Errorf("%s execution error: %w", oepFieldTextMapping, err)
		}
		r, err := s.AsBytes()
		if err != nil {
			return nil, fmt.Errorf("%s extraction error: %w", oepFieldTextMapping, err)
		}
		body.Input = append(body.Input, string(r))
	} else {
		b, err := msg.AsBytes()
		if err != nil {
			return nil, err
		}
		body.Input = append(body.Input, string(b))
	}
	resp, err := p.client.CreateEmbeddings(ctx, body)
	if err != nil {
		return nil, err
	}
	if len(resp.Data) != 1 {
		return nil, fmt.Errorf("expected a single embeddings response, got: %d", len(resp.Data))
	}
	embd := resp.Data[0]
	data := make([]any, len(embd.Embedding))
	for i, f := range embd.Embedding {
		data[i] = f
	}
	msg = msg.Copy()
	msg.SetStructuredMut(data)
	return service.MessageBatch{msg}, nil
}
