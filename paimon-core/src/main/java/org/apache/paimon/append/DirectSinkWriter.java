/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.append;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.BundleRecords;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.memory.MemorySegmentPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Directly sink data to file, no memory cache here, use OrcWriter/ParquetWrite/etc directly write
 * data. May cause out-of-memory.
 */
class DirectSinkWriter implements SinkWriter {

    private final Supplier<RowDataRollingFileWriter> writerSupplier;
    private RowDataRollingFileWriter writer;

    DirectSinkWriter(Supplier<RowDataRollingFileWriter> writerSupplier) {
        this.writerSupplier = writerSupplier;
    }

    @Override
    public boolean write(InternalRow data) throws IOException {
        if (writer == null) {
            writer = writerSupplier.get();
        }
        writer.write(data);
        return true;
    }

    @Override
    public void writeBundle(BundleRecords bundle) throws IOException {
        if (writer == null) {
            writer = writerSupplier.get();
        }
        writer.writeBundle(bundle);
    }

    @Override
    public List<DataFileMeta> flush() throws IOException {
        List<DataFileMeta> flushedFiles = new ArrayList<>();
        if (writer != null) {
            writer.close();
            flushedFiles.addAll(writer.result());
            writer = null;
        }
        return flushedFiles;
    }

    @Override
    public boolean flushMemory() {
        return false;
    }

    @Override
    public long memoryOccupancy() {
        return 0;
    }

    @Override
    public void close() {
        if (writer != null) {
            writer.abort();
            writer = null;
        }
    }

    @Override
    public void setMemoryPool(MemorySegmentPool memoryPool) {
        // do nothing
    }

    @Override
    public boolean bufferSpillableWriter() {
        return false;
    }
}
