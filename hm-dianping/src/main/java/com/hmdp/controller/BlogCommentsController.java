package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.entity.BlogComments;
import com.hmdp.mapper.BlogCommentsMapper;
import com.hmdp.utils.UserHolder;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import javax.annotation.Resource;
import java.util.*;

@RestController
@RequestMapping("/blog-comments")
public class BlogCommentsController {
    @Resource private JdbcTemplate db;
    @Resource private BlogCommentsMapper mapper;

    public static class Input {
        public Long blogId;
        public String content;
    }

    private boolean lock(Long blog) {
        return !db.queryForList("select id from tb_blog where id=? for update", Long.class, blog).isEmpty();
    }

    private void change(long blog, int delta) {
        if (db.update("update tb_blog set comments=comments+? where id=?",delta,blog)!=1)
            throw new IllegalStateException("评论计数失败");
    }

    @PostMapping
    @Transactional
    public Result post(@RequestBody Input input) {
        String text = input.content == null ? "" : input.content.trim();
        if (cn.hutool.core.util.StrUtil.isBlank(text) || text.codePointCount(0,text.length())>255)
            return Result.fail("评论应为 1 到 255 字");
        if (!lock(input.blogId)) return Result.fail("笔记不存在");
        BlogComments row = new BlogComments();
        row.setBlogId(input.blogId);
        row.setUserId(UserHolder.getUser().getId());
        row.setContent(text);
        row.setStatus(0);
        row.setParentId(0L);
        row.setAnswerId(0L);
        if (mapper.insert(row)!=1) throw new IllegalStateException("评论失败");
        change(input.blogId,1);
        return Result.ok(row.getId());
    }

    @DeleteMapping("/{id}")
    @Transactional
    public Result remove(@PathVariable Long id) {
        BlogComments row = mapper.selectById(id);
        Long uid = UserHolder.getUser().getId();
        if (row==null || !uid.equals(row.getUserId()) || !lock(row.getBlogId()))
            return Result.fail("只能删除自己的评论");
        if (db.update("update tb_blog_comments set status=3 where id=? and blog_id=? and user_id=? and parent_id=0 and status=0",
                id,row.getBlogId(),uid)==1) change(row.getBlogId(),-1);
        return Result.ok();
    }

    @GetMapping
    public Result list(@RequestParam Long blogId,@RequestParam(required=false) Long beforeId) {
        List<Map<String,Object>> rows = db.queryForList("select c.id,c.content,u.nick_name as name,c.user_id=? as mine " +
                "from tb_blog_comments c left join tb_user u on u.id=c.user_id where c.blog_id=? and c.parent_id=0 " +
                "and c.status=0 and c.id<? order by c.id desc limit 11",
                UserHolder.getUser().getId(),blogId,beforeId==null ? Long.MAX_VALUE : beforeId);
        Map<String,Object> page = new HashMap<>();
        page.put("more",rows.size()>10);
        if (rows.size()>10) rows.remove(10);
        page.put("list",rows);
        if (!rows.isEmpty()) page.put("next",rows.get(rows.size()-1).get("id"));
        return Result.ok(page);
    }
}
