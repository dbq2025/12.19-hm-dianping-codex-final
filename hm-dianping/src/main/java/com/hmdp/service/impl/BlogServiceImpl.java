package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationAdapter;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.entity.Follow;
import com.hmdp.entity.User;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.service.BlogImages;
import com.hmdp.service.IBlogService;
import org.springframework.transaction.annotation.Transactional;
import com.hmdp.service.IFollowService;
import com.hmdp.service.IUserService;
import com.hmdp.utils.SystemConstants;
import com.hmdp.utils.UserHolder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.FEED_KEY;

/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class BlogServiceImpl extends ServiceImpl<BlogMapper, Blog> implements IBlogService {

    @Resource
    private IUserService userService;

    @Resource
    private BlogImages blogImages;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private IFollowService followService;

    @Override
    public Result queryHotBlog(Integer current) {
        // 根据用户查询
        Page<Blog> page = query()
                .orderByDesc("liked")
                .page(new Page<>(current, SystemConstants.MAX_PAGE_SIZE));
        // 获取当前页数据
        List<Blog> records = page.getRecords();
        // 查询用户
        records.forEach(blog -> {
            this.queryBlogUser(blog);
            this.isBlogLiked(blog);
        });
        return Result.ok(records);
    }

    @Override
    public Result queryBlogById(Long id) {
        // 1.查询blog
        Blog blog = getById(id);
        if (blog == null) {
            return Result.fail("笔记不存在！");
        }
        // 2.查询blog有关的用户
        queryBlogUser(blog);
        // 3.查询blog是否被点赞
        isBlogLiked(blog);
        return Result.ok(blog);
    }

    private void isBlogLiked(Blog blog) {
        // 1.获取登录用户
        UserDTO user = UserHolder.getUser();
        if (user == null) {
            // 用户未登录，无需查询是否点赞
            return;
        }
        blog.setIsLike(db.queryForObject("select count(*) from tb_blog_like where blog_id=? and user_id=?",
                Integer.class, blog.getId(), user.getId()) > 0);
    }

    @Resource
    private JdbcTemplate db;

    @Override
    @Transactional
    public Result likeBlog(Long id, Boolean liked) {
        long uid = UserHolder.getUser().getId();
        if (db.queryForList("select id from tb_blog where id=? for update", Long.class, id).isEmpty())
            return Result.fail("笔记不存在");
        boolean exists = !db.queryForList("select user_id from tb_blog_like where blog_id=? and user_id=? for update",
                Long.class, id, uid).isEmpty();
        if (liked != null && liked == exists) return Result.ok(exists);
        if (exists) db.update("delete from tb_blog_like where blog_id=? and user_id=?", id, uid);
        else db.update("insert into tb_blog_like(blog_id,user_id) values (?,?)", id, uid);
        if (db.update("update tb_blog set liked=liked+? where id=?", exists ? -1 : 1, id) != 1)
            throw new IllegalStateException("点赞更新失败");
        return Result.ok(!exists);
    }

    @Override
    public Result queryBlogLikes(Long id) {
        List<Long> ids = db.queryForList("select user_id from tb_blog_like where blog_id=? order by liked_at,user_id limit 5",
                Long.class, id);
        if (ids.isEmpty()) return Result.ok(Collections.emptyList());
        String idStr = StrUtil.join(",", ids);
        // 3.根据用户id查询用户 WHERE id IN ( 5 , 1 ) ORDER BY FIELD(id, 5, 1)
        List<UserDTO> userDTOS = userService.query()
                .in("id", ids).last("ORDER BY FIELD(id," + idStr + ")").list()
                .stream()
                .map(user -> BeanUtil.copyProperties(user, UserDTO.class))
                .collect(Collectors.toList());
        // 4.返回
        return Result.ok(userDTOS);
    }

    @Override
    @Transactional
    public Result saveBlog(Blog blog) {
        // 1.获取登录用户
        UserDTO user = UserHolder.getUser();
        if (StrUtil.isBlank(blog.getTitle()) || blog.getTitle().length()>255 ||
                StrUtil.isBlank(blog.getContent()) || blog.getContent().length()>2048 ||
                blog.getImages()==null || blog.getImages().length()>2048 || blog.getImages().split(",", -1).length>9 ||
                db.queryForObject("select count(*) from tb_shop where id=?", Integer.class, blog.getShopId())==0)
            return Result.fail("请检查商铺、标题、正文和图片");
        blog.setId(null);
        blog.setCreateTime(null);
        blog.setUpdateTime(null);
        blog.setLiked(0);
        blog.setComments(0);
        blog.setUserId(user.getId());
        // 2.保存探店笔记
        boolean isSuccess = save(blog);
        if(!isSuccess){
            return Result.fail("新增笔记失败!");
        }
        blogImages.bind(blog.getImages(), user.getId(), blog.getId());
        // 3.查询笔记作者的所有粉丝 select * from tb_follow where follow_user_id = ?
        List<Follow> follows = followService.query().eq("follow_user_id", user.getId()).list();
        long published = System.currentTimeMillis();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronizationAdapter() {
            @Override public void afterCommit() {
                for (Follow follow : follows) {
                    try {
                        stringRedisTemplate.opsForZSet().add(FEED_KEY + follow.getUserId(), blog.getId().toString(), published);
                    } catch (RuntimeException failure) {
                        org.slf4j.LoggerFactory.getLogger(BlogServiceImpl.class).error(
                                "Feed 待补投 blog={} recipient={} score={}", blog.getId(), follow.getUserId(), published);
                    }
                }
            }
        });
        return Result.ok(blog.getId());
    }

    @Override
    public Result queryBlogOfFollow(Long max, Integer offset) {
        // 1.获取当前用户
        Long userId = UserHolder.getUser().getId();
        // 2.查询收件箱 ZREVRANGEBYSCORE key Max Min LIMIT offset count
        String key = FEED_KEY + userId;
        Set<ZSetOperations.TypedTuple<String>> typedTuples = stringRedisTemplate.opsForZSet()
                .reverseRangeByScoreWithScores(key, 0, max, offset, 2);
        // 3.非空判断
        if (typedTuples == null || typedTuples.isEmpty()) {
            return Result.ok();
        }
        // 4.解析数据：blogId、minTime（时间戳）、offset
        List<Long> ids = new ArrayList<>(typedTuples.size());
        long minTime = 0; // 2
        int os = 0;
        for (ZSetOperations.TypedTuple<String> tuple : typedTuples) { // 5 4 4 2 2
            // 4.1.获取id
            ids.add(Long.valueOf(tuple.getValue()));
            // 4.2.获取分数(时间戳）
            long time = tuple.getScore().longValue();
            if(time == minTime){
                os++;
            }else{
                minTime = time;
                os = 1;
            }
        }

        // 5.根据id查询blog
        String idStr = StrUtil.join(",", ids);
        List<Blog> blogs = query().in("id", ids).last("ORDER BY FIELD(id," + idStr + ")").list();

        for (Blog blog : blogs) {
            // 5.1.查询blog有关的用户
            queryBlogUser(blog);
            // 5.2.查询blog是否被点赞
            isBlogLiked(blog);
        }

        // 6.封装并返回
        ScrollResult r = new ScrollResult();
        r.setList(blogs);
        // Redis 的最大分数包含边界值，同一时间戳跨页时需跳过此前已返回的笔记。
        r.setOffset(minTime == max ? offset + os : os);
        r.setMinTime(minTime);

        return Result.ok(r);
    }

    private void queryBlogUser(Blog blog) {
        Long userId = blog.getUserId();
        User user = userService.getById(userId);
        blog.setName(user.getNickName());
        blog.setIcon(user.getIcon());
    }
}
