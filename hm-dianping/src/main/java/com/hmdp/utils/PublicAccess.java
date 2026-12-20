package com.hmdp.utils;

import java.lang.annotation.*;

/** 仅标在允许游客调用的处理方法上。 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface PublicAccess {
}
