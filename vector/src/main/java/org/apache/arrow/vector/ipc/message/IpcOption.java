/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.vector.ipc.message;

import java.util.Objects;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.types.MetadataVersion;

/** Options for writing Arrow IPC data. */
public class IpcOption {

  // Write the pre-0.15.0 encapsulated IPC message format
  // consisting of a 4-byte prefix instead of 8 byte
  public final boolean write_legacy_ipc_format;

  // The metadata version. Defaults to V5.
  public final MetadataVersion metadataVersion;

  private final CodecType codecType;

  public IpcOption() {
    this(false, MetadataVersion.DEFAULT);
  }

  public IpcOption(boolean writeLegacyIpcFormat, MetadataVersion metadataVersion) {
    this(writeLegacyIpcFormat, metadataVersion, CodecType.NO_COMPRESSION);
  }

  private IpcOption(
      boolean writeLegacyIpcFormat, MetadataVersion metadataVersion, CodecType codecType) {
    this.write_legacy_ipc_format = writeLegacyIpcFormat;
    this.metadataVersion = metadataVersion;
    this.codecType = Objects.requireNonNull(codecType, "codecType");
  }

  /**
   * Returns a copy that uses the given codec when unloading vectors into a record batch. A writer
   * with an explicit codec argument uses that argument. A serializer writes the buffers of an
   * existing batch as stored.
   */
  public IpcOption withCompression(CodecType codecType) {
    return new IpcOption(write_legacy_ipc_format, metadataVersion, codecType);
  }

  /** Gets a codec for a new unloader or writer using the installed codec providers. */
  public CompressionCodec createCompressionCodec() {
    return codecType == CodecType.NO_COMPRESSION
        ? NoCompressionCodec.INSTANCE
        : CompressionCodec.Factory.INSTANCE.createCodec(codecType);
  }

  public static final IpcOption DEFAULT = new IpcOption();
}
