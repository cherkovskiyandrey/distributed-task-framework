package com.distributed_task_framework.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Value;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.type.TypeFactory;

import java.lang.reflect.Type;

@Value
public class TypeDef<T> {
    private static final TypeFactory TYPE_FACTORY = new JsonMapper().getTypeFactory();

    JavaType javaType;

    public static <T> TypeDef<T> of(Class<T> cls) {
        return new TypeDef<>(asJavaType(cls));
    }

    public static <T> TypeDef<T> of(TypeReference<T> typeReference) {
        return new TypeDef<>(asJavaType(typeReference.getType()));
    }

    @JsonCreator(mode = JsonCreator.Mode.PROPERTIES)
    public static <T> TypeDef<T> of(@JsonProperty("javaType") JavaType javaType) {
        return new TypeDef<>(javaType);
    }

    private static JavaType asJavaType(Type type) {
        return TYPE_FACTORY.constructType(type);
    }
}
