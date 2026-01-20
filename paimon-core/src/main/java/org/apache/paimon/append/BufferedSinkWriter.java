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
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.RowBuffer;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.memory.MemorySegmentPool;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Use buffered writer, segment pooled from segment pool. When spillable, may delay checkpoint
 * acknowledge time. When non-spillable, may cause too many small files.
 */
class BufferedSinkWriter implements SinkWriter {

    private final IOManager ioManager;
    private final RowType writeSchema;
    private final boolean spillable;
    private final MemorySize maxDiskSize;
    private final String compression;
    private final Supplier<RowDataRollingFileWriter> writerSupplier;
    private RowBuffer writeBuffer;

    BufferedSinkWriter(
            IOManager ioManager,
            MemorySegmentPool memoryPool,
            RowType writeSchema,
            boolean spillable,
            MemorySize maxDiskSize,
            String compression,
            Supplier<RowDataRollingFileWriter> writerSupplier) {
        this.ioManager = ioManager;
        this.writeSchema = writeSchema;
        this.spillable = spillable;
        this.maxDiskSize = maxDiskSize;
        this.compression = compression;
        this.writerSupplier = writerSupplier;
        setMemoryPool(memoryPool);
    }

    @Override
    public boolean write(InternalRow data) throws IOException {
        return writeBuffer.put(data);
    }

    @Override
    public List<DataFileMeta> flush() throws IOException {
        List<DataFileMeta> flushedFiles = new ArrayList<>();
        if (writeBuffer != null) {
            writeBuffer.complete();
            RowDataRollingFileWriter writer = writerSupplier.get();
            IOException exception = null;
            try (RowBuffer.RowBufferIterator iterator = writeBuffer.newIterator()) {
                while (iterator.advanceNext()) {
                    writer.write(iterator.getRow());
                }
            } catch (IOException e) {
                exception = e;
            } finally {
                if (exception != null) {
                    IOUtils.closeQuietly(writer);
                    // cleanup code that might throw another exception
                    throw exception;
                }
                writer.close();
            }
            flushedFiles.addAll(writer.result());
            // reuse writeBuffer
            writeBuffer.reset();
        }
        return flushedFiles;
    }

    @Override
    public long memoryOccupancy() {
        return writeBuffer.memoryOccupancy();
    }

    @Override
    public void close() {
        if (writeBuffer != null) {
            writeBuffer.reset();
            writeBuffer = null;
        }
    }

    @Override
    public void setMemoryPool(MemorySegmentPool memoryPool) {
        writeBuffer =
                RowBuffer.getBuffer(
                        ioManager,
                        memoryPool,
                        new InternalRowSerializer(writeSchema),
                        spillable,
                        maxDiskSize,
                        compression);
    }

    @Override
    public boolean bufferSpillableWriter() {
        return spillable;
    }

    @Override
    public boolean flushMemory() throws IOException {
        return writeBuffer.flushMemory();
    }

    RowBuffer getWriteBuffer() {
        return writeBuffer;
    }
}
