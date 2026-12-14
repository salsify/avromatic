# frozen_string_literal: true

# Benchmarks for constructing large trees of Avromatic models.
#
# Usage:
#   bundle exec rake benchmark:model_construction
#
# Environment variables:
#   VARIANTS   - number of variant records per product (default: 50)
#   PROPERTIES - number of property records per variant (default: 10)
#   BENCHMARKS - comma separated list of benchmark names to run (default: all)
#   WARMUP     - warmup time in seconds for each benchmark (default: 3)
#   TIME       - measurement time in seconds for each benchmark (default: 5)
#   LABEL      - label for this run, e.g. master or pr. Each labeled run saves its results to
#                tmp/benchmarks and compares them with the results of earlier labeled runs.

$LOAD_PATH.unshift File.expand_path('../lib', __dir__)

require 'benchmark/ips'
require 'fileutils'
require 'avro/builder'
require 'avromatic'
require 'active_support/core_ext/hash/keys'

Avromatic.nested_models = Avromatic::ModelRegistry.new

SCHEMA = Avro::Builder.build_schema do
  namespace 'bench'

  enum :status, symbols: [:draft, :active, :archived]

  record :dimensions do
    required :width, :double
    required :height, :double
    required :depth, :double
  end

  record :image do
    required :url, :string
    optional :caption, :string
  end

  record :money do
    required :amount, :long
    required :currency, :string
  end

  record :property do
    required :name, :string
    optional :value, union(:string, :int, :boolean, :money)
    optional :unit, :string
  end

  record :variant do
    required :sku, :string
    required :quantity, :long
    required :dimensions, :dimensions
    optional :image, :image
    required :properties, array(:property)
  end

  record :product do
    required :id, :string
    required :name, :string
    required :count, :int
    required :price, :double
    required :active, :boolean
    required :status, :status
    required :created_at, :long, logical_type: 'timestamp-millis'
    optional :description, :string
    required :tags, array(:string)
    required :labels, map(:string)
    required :list_price, union(:string, :money)
    required :images, map(:image)
    required :variants, array(:variant)
  end
end

Product = Avromatic::Model.model(schema: SCHEMA)

VARIANTS = Integer(ENV.fetch('VARIANTS', 50))
PROPERTIES = Integer(ENV.fetch('PROPERTIES', 10))

def build_property(index)
  value = case index % 4
          when 0 then "value-#{index}"
          when 1 then index
          when 2 then index.even?
          when 3 then { amount: index * 100, currency: 'USD' }
          end
  { name: "property-#{index}", value: value, unit: index.even? ? 'cm' : nil }
end

def build_variant(index)
  {
    sku: "SKU-#{index}",
    quantity: index * 1_000,
    dimensions: { width: 1.5, height: 2.5, depth: 3.5 },
    image: index.even? ? { url: "https://example.com/#{index}.png", caption: "Image #{index}" } : nil,
    properties: Array.new(PROPERTIES) { |property_index| build_property(property_index) }
  }
end

SYMBOL_KEYED_ATTRIBUTES = {
  id: 'product-1',
  name: 'Product One',
  count: 42,
  price: 19.99,
  active: true,
  status: 'active',
  created_at: Time.at(1_700_000_000, 123, :millisecond),
  description: 'A product with a large tree of nested records',
  tags: Array.new(10) { |i| "tag-#{i}" },
  labels: Array.new(10) { |i| ["label-#{i}", "value-#{i}"] }.to_h,
  list_price: { amount: 1999, currency: 'USD' },
  images: Array.new(5) { |i| ["image-#{i}", { url: "https://example.com/#{i}.png", caption: nil }] }.to_h,
  variants: Array.new(VARIANTS) { |i| build_variant(i) }
}.deep_freeze

STRING_KEYED_ATTRIBUTES = SYMBOL_KEYED_ATTRIBUTES.deep_stringify_keys.deep_freeze

PRODUCT = Product.new(SYMBOL_KEYED_ATTRIBUTES)

# Attributes where all nested records are already model instances
MODEL_ATTRIBUTES = PRODUCT.attributes.freeze

ENCODED_PRODUCT = PRODUCT.avro_raw_value

# A minimal in-memory schema registry and schema store for the messaging benchmarks
class InMemorySchemaRegistry
  def initialize
    @ids_by_subject = {}
    @schemas_by_id = {}
  end

  def register(subject, schema)
    @ids_by_subject.fetch(subject) do
      id = @ids_by_subject.size + 1
      @schemas_by_id[id] = schema.to_s
      @ids_by_subject[subject] = id
    end
  end

  def fetch(id)
    @schemas_by_id.fetch(id)
  end
end

class InMemorySchemaStore
  def initialize(schemas)
    @schemas_by_fullname = schemas.to_h { |schema| [schema.fullname, schema] }
  end

  def find(fullname, _namespace = nil)
    @schemas_by_fullname.fetch(fullname)
  end
end

SCHEMA_REGISTRY = InMemorySchemaRegistry.new
Avromatic.messaging = Avromatic::Messaging.new(
  registry: SCHEMA_REGISTRY,
  schema_store: InMemorySchemaStore.new([SCHEMA]),
  logger: Logger.new(nil)
)

MESSAGE_ENCODED_PRODUCT = PRODUCT.avro_message_value
MESSAGE_DECODER = Avromatic::Model::MessageDecoder.new(Product, schema_registry: SCHEMA_REGISTRY)

# Sanity check that the different inputs produce equivalent models
raise 'string keys mismatch' unless Product.new(STRING_KEYED_ATTRIBUTES) == PRODUCT
raise 'model attributes mismatch' unless Product.new(MODEL_ATTRIBUTES) == PRODUCT
raise 'decode mismatch' unless Product.avro_raw_decode(value: ENCODED_PRODUCT) == PRODUCT
raise 'message decode mismatch' unless Product.avro_message_decode(MESSAGE_ENCODED_PRODUCT) == PRODUCT
raise 'message decoder mismatch' unless MESSAGE_DECODER.decode(MESSAGE_ENCODED_PRODUCT) == PRODUCT

BENCHMARKS = {
  'new (symbol keys)' => -> { Product.new(SYMBOL_KEYED_ATTRIBUTES) },
  'new (string keys)' => -> { Product.new(STRING_KEYED_ATTRIBUTES) },
  'new (nested models)' => -> { Product.new(MODEL_ATTRIBUTES) },
  'avro_raw_decode' => -> { Product.avro_raw_decode(value: ENCODED_PRODUCT) },
  'avro_message_decode' => -> { Product.avro_message_decode(MESSAGE_ENCODED_PRODUCT) },
  'MessageDecoder#decode' => -> { MESSAGE_DECODER.decode(MESSAGE_ENCODED_PRODUCT) }
}.freeze

selected = ENV.fetch('BENCHMARKS', BENCHMARKS.keys.join(',')).split(',').map(&:strip)

num_models = 1 + SYMBOL_KEYED_ATTRIBUTES[:images].size + 1 + (VARIANTS * (2 + PROPERTIES + (PROPERTIES / 4))) +
             (VARIANTS / 2)
puts "#{RUBY_DESCRIPTION} (YJIT #{defined?(RubyVM::YJIT) && RubyVM::YJIT.enabled? ? 'enabled' : 'disabled'})"
puts "Each tree contains #{num_models} models (VARIANTS=#{VARIANTS}, PROPERTIES=#{PROPERTIES})"
puts

run_label = ENV.fetch('LABEL', nil)
if run_label
  FileUtils.mkdir_p('tmp/benchmarks')

  # Comparing with saved results computes bootstrap statistics before the first benchmark, which
  # slows YJIT-compiled code that runs afterwards. Compute them up front so that every labeled
  # run starts in the same state.
  require 'kalibera'
  Benchmark::IPS::Stats::Bootstrap.new([1.0, 2.0, 3.0], 0.95)
end

BENCHMARKS.slice(*selected).each do |label, block|
  Benchmark.ips do |x|
    x.config(warmup: Float(ENV.fetch('WARMUP', 3)), time: Float(ENV.fetch('TIME', 5)),
             stats: :bootstrap, confidence: 95)

    if run_label
      x.report("#{label} (#{run_label})", &block)
      x.save!("tmp/benchmarks/model_construction-#{label.gsub(/\W+/, '-')}.json")
      x.compare!(order: :baseline)
    else
      x.report(label, &block)
    end
  end
end
