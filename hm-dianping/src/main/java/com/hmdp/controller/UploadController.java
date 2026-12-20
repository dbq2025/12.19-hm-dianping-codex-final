package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.service.BlogImages;
import com.hmdp.utils.UserHolder;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

@RestController
@RequestMapping("upload")
public class UploadController {
    private final BlogImages images;

    public UploadController(BlogImages images) {
        this.images = images;
    }

    @PostMapping("blog")
    public Result uploadImage(@RequestParam("file") MultipartFile file) {
        return Result.ok(images.upload(file, UserHolder.getUser().getId()));
    }

    @DeleteMapping("blog/delete")
    public Result deleteBlogImg(@RequestParam("name") String name) {
        images.delete(name, UserHolder.getUser().getId());
        return Result.ok();
    }
}
