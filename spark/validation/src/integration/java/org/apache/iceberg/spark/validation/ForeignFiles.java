/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.validation;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** Writes files that Spark can read but not write, like other engines do. */
class ForeignFiles {
  private ForeignFiles() {}

  /**
   * Deletes the rows of an unpartitioned table where columns have a value. Several columns and
   * their values are separated by {@code |}, several keys by {@code &}.
   */
  static void deleteWhereEqual(Table table, Map<String, String> options) throws IOException {
    List<String> columns = List.of(options.get("column").split("\\|"));
    Schema deleteSchema = table.schema().select(columns);
    OutputFile file = newFile(table, "delete-" + options.get("name") + ".parquet");
    EqualityDeleteWriter<Record> writer =
        Parquet.writeDeletes(file)
            .forTable(table)
            .rowSchema(deleteSchema)
            .createWriterFunc(GenericParquetWriter::create)
            .equalityFieldIds(
                columns.stream().mapToInt(name -> deleteSchema.findField(name).fieldId()).toArray())
            .buildEqualityWriter();
    try (writer) {
      for (String key : options.getOrDefault("value", "").split("&")) {
        String[] values = key.isEmpty() ? new String[0] : key.split("\\|");
        GenericRecord row = GenericRecord.create(deleteSchema);
        for (int pos = 0; pos < columns.size(); pos += 1) {
          set(row, columns.get(pos), pos < values.length ? values[pos] : null);
        }

        writer.write(row);
      }
    }

    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
  }

  private static void set(GenericRecord row, String column, String text) {
    Types.StructType struct = row.struct();
    Type type = new Schema(struct.fields()).findType(column);
    Object value = Conversions.fromPartitionString(type, text);
    if (column.contains(".")) {
      String[] path = column.split("\\.");
      Record nested = GenericRecord.create(struct.fieldType(path[0]).asStructType());
      nested.setField(path[1], value);
      row.setField(path[0], nested);
    } else {
      row.setField(column, value);
    }
  }

  /** Appends an Avro file whose first column is an enum with the values A, B and null. */
  static void appendAvroEnums(Table table) throws IOException {
    org.apache.avro.Schema schema =
        SchemaBuilder.record("root")
            .fields()
            .name(table.schema().columns().get(0).name())
            .type()
            .nullable()
            .enumeration("symbols")
            .symbols("A", "B")
            .enumDefault("A")
            .endRecord();
    org.apache.avro.Schema enumSchema = schema.getFields().get(0).schema().getTypes().get(0);
    OutputFile file = newFile(table, "enums.avro");
    try (DataFileWriter<GenericData.Record> writer =
        new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
      writer.create(schema, file.createOrOverwrite());
      for (String symbol : List.of("A", "B", "")) {
        GenericData.Record row = new GenericData.Record(schema);
        row.put(0, symbol.isEmpty() ? null : new GenericData.EnumSymbol(enumSchema, symbol));
        writer.append(row);
      }
    }

    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withInputFile(file.toInputFile())
            .withRecordCount(3)
            .build();
    // the file has no field IDs
    table
        .updateProperties()
        .set(
            "schema.name-mapping.default",
            NameMappingParser.toJson(MappingUtil.create(table.schema())))
        .commit();
    table.newAppend().appendFile(dataFile).commit();
  }

  private static OutputFile newFile(Table table, String name) {
    return table.io().newOutputFile(table.locationProvider().newDataLocation(name));
  }
}
