# frozen_string_literal: true

require 'avromatic/io'
require 'avromatic/model/types/abstract_type'

module Avromatic
  module Model
    module Types
      class UnionType < AbstractType
        attr_reader :member_types, :value_classes, :input_classes

        def initialize(member_types:)
          super()
          @member_types = member_types
          @value_classes = member_types.flat_map(&:value_classes)
          @input_classes = member_types.flat_map(&:input_classes).uniq
        end

        def name
          "union[#{member_types.map(&:name).join(', ')}]"
        end

        def coerce(input)
          return input if coerced?(input)

          result = nil
          if input.is_a?(Avromatic::IO::UnionDatum)
            result = member_types[input.member_index].coerce(input.datum)
          else
            member_types.find do |member_type|
              result = safe_coerce(member_type, input)
            end
          end

          raise ArgumentError.new("Could not coerce '#{input.inspect}' to #{name}") if result.nil?

          result
        end

        def coerced?(value)
          return false if value.is_a?(Avromatic::IO::UnionDatum)

          value.nil? || member_types.any? do |member_type|
            member_type.coerced?(value)
          end
        end

        def coercible?(input)
          return true if input.is_a?(Avromatic::IO::UnionDatum)

          coerced?(input) || member_types.any? do |member_type|
            member_type.coercible?(input)
          end
        end

        def serialize(value, strict)
          # Avromatic does not treat the null of an optional field as part of the union
          return nil if value.nil?

          member_index = find_index(value)
          if member_index.nil?
            raise ArgumentError.new("Expected #{value.inspect} to be one of #{value_classes.map(&:name)}")
          end

          serialized_value = member_types[member_index].serialize(value, strict)
          if !strict && Avromatic.use_custom_datum_writer
            serialized_value = Avromatic::IO::UnionDatum.new(member_index, serialized_value)
          end
          serialized_value
        end

        def referenced_model_classes
          member_types.flat_map(&:referenced_model_classes).tap(&:uniq!).freeze
        end

        private

        def find_index(value)
          if value.is_a?(::Integer)
            if Avromatic::Model::Types::IntegerType.in_range?(value)
              return member_types.index { |member_type| member_type.is_a?(Avromatic::Model::Types::IntegerType) } ||
                     member_types.index { |member_type| member_type.is_a?(Avromatic::Model::Types::BigIntType) }
            elsif Avromatic::Model::Types::BigIntType.in_range?(value)
              return member_types.index { |member_type| member_type.is_a?(Avromatic::Model::Types::BigIntType) }
            end
          end

          # The matching member type only depends on the value's class so cache it
          member_index_by_value_class.fetch(value.class) do |value_class|
            member_index_by_value_class[value_class] = member_types.find_index do |member_type|
              member_type.value_classes.any? { |member_value_class| value.is_a?(member_value_class) }
            end
          end
        end

        def member_index_by_value_class
          @member_index_by_value_class ||= {}
        end

        def safe_coerce(member_type, input)
          if member_type.is_a?(Avromatic::Model::Types::RecordType)
            # RecordType#coercible? has to build the record to determine if it's valid so
            # build it once here rather than once in coercible? and again in coerce
            result = member_type.coerce(input)
            result if member_type.valid_value?(result)
          elsif member_type.coercible?(input)
            member_type.coerce(input)
          end
        rescue StandardError
          nil
        end
      end
    end
  end
end
