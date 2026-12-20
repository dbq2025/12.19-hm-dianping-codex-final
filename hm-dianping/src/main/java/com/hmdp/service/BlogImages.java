package com.hmdp.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.MemoryCacheImageInputStream;
import java.awt.image.BufferedImage;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.*;
import java.util.Iterator;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.springframework.http.HttpStatus.*;

@Slf4j
@Service
public class BlogImages {
    private static final Pattern PATH = Pattern.compile("/blogs/[0-9a-f-]{36}\\.(jpg|png)");
    private final JdbcTemplate jdbc;
    private final Path root;

    public BlogImages(JdbcTemplate jdbc, @Value("${hmdp.upload.root:../hmdp-nginx/html/hmdp/imgs}") String directory) {
        this.jdbc = jdbc;
        this.root = Paths.get(directory).toAbsolutePath().normalize().resolve("blogs");
    }

    private Path resolve(String path) throws IOException {
        if (!PATH.matcher(path).matches()) throw new ResponseStatusException(BAD_REQUEST, "图片路径无效");
        Files.createDirectories(root);
        Path target = root.resolve(path.substring("/blogs/".length()));
        if (!root.toRealPath().equals(root) || Files.isSymbolicLink(target)) {
            throw new ResponseStatusException(FORBIDDEN, "图片目录无效");
        }
        return target;
    }

    public String upload(MultipartFile file, long user) {
        if (file.getSize() > 2 * 1024 * 1024) throw new ResponseStatusException(PAYLOAD_TOO_LARGE, "图片不能超过 2 MiB");
        BufferedImage image;
        String format;
        try (InputStream input = file.getInputStream();
             MemoryCacheImageInputStream stream = new MemoryCacheImageInputStream(input)) {
            Iterator<ImageReader> readers = ImageIO.getImageReaders(stream);
            if (!readers.hasNext()) throw new ResponseStatusException(BAD_REQUEST, "图片无效");
            ImageReader reader = readers.next();
            try {
                reader.setInput(stream);
                String type = reader.getFormatName();
                if ((!type.equalsIgnoreCase("JPEG") && !type.equalsIgnoreCase("PNG"))
                        || (long) reader.getWidth(0) * reader.getHeight(0) > 12000000) {
                    throw new ResponseStatusException(BAD_REQUEST, "仅支持不超过 1200 万像素的 JPEG 或 PNG");
                }
                format = type.equalsIgnoreCase("JPEG") ? "jpg" : "png";
                image = reader.read(0);
            } finally {
                reader.dispose();
            }
        } catch (IOException e) {
            throw new ResponseStatusException(BAD_REQUEST, "图片无法解码");
        }
        String path = "/blogs/" + UUID.randomUUID() + "." + format;
        Path target = null;
        try {
            target = resolve(path);
            try (OutputStream out = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW)) {
                if (!ImageIO.write(image, format, out)) throw new IOException("编码失败");
            }
            if (Files.size(target) > 2 * 1024 * 1024) throw new ResponseStatusException(PAYLOAD_TOO_LARGE, "编码后图片过大");
            jdbc.update("INSERT INTO tb_blog_upload(path,user_id) VALUES(?,?)", path, user);
            return path;
        } catch (FileAlreadyExistsException e) {
            throw new ResponseStatusException(CONFLICT, "图片保存冲突");
        } catch (IOException | RuntimeException e) {
            if (target != null) {
                try {
                    Files.deleteIfExists(target);
                } catch (IOException cleanup) {
                    log.error("图片补偿失败 {}", path);
                }
            }
            if (e instanceof ResponseStatusException) throw (ResponseStatusException) e;
            throw new ResponseStatusException(INTERNAL_SERVER_ERROR, "图片保存失败");
        }
    }

    // 在笔记事务内执行。与删除竞争同一行，失败时整篇笔记回滚。
    public void bind(String images, long user, long blog) {
        if (images == null || images.isEmpty()) return;
        for (String url : images.split(",", -1)) {
            if (!url.startsWith("/imgs/") || !PATH.matcher(url.substring(5)).matches()
                    || jdbc.update("UPDATE tb_blog_upload SET blog_id=? WHERE path=? AND user_id=? AND blog_id IS NULL",
                            blog, url.substring(5), user) != 1) {
                throw new ResponseStatusException(FORBIDDEN, "只能发布本人的未使用图片");
            }
        }
    }

    public void delete(String path, long user) {
        try {
            Path target = resolve(path);
            if (jdbc.update("DELETE FROM tb_blog_upload WHERE path=? AND user_id=? AND blog_id IS NULL", path, user) != 1) {
                throw new ResponseStatusException(FORBIDDEN, "只能删除本人的未发布图片");
            }
            Files.delete(target);
        } catch (IOException e) {
            log.error("图片删除待核对 {}", path);
            throw new ResponseStatusException(INTERNAL_SERVER_ERROR, "图片删除失败");
        }
    }
}
