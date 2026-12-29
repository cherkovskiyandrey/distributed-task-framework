package com.distributed_task_framework.service.impl;

import com.distributed_task_framework.service.TaskSerializer;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.experimental.FieldDefaults;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;

@FieldDefaults(level = AccessLevel.PRIVATE, makeFinal = true)
@RequiredArgsConstructor
public class JsonTaskSerializerImpl implements TaskSerializer {
    JsonMapper jsonMapper;

    @Override
    public <T> T readValue(byte[] message, Class<T> cls) throws IOException {
        return jsonMapper.readValue(message, cls);
    }

    @Override
    public <T> T readValue(byte[] message, JavaType type) throws IOException {
        return jsonMapper.readValue(message, type);
    }

    @Override
    public <T> byte[] writeValue(T dto) throws IOException {
        if (dto == null) {
            return null;
        }
        return jsonMapper.writeValueAsBytes(dto);
    }
}
