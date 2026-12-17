import { defineStore } from 'pinia';
import { blogApi } from '../api/services';
import { useUserStore } from './user';

export const useBlogStore = defineStore('blog', {
  state: () => ({ blogs: [], blogDetails: {}, loading: false, error: '', requestId: 0, thumbRevision: 0 }),
  getters: {
    getBlogById: state => id => state.blogDetails[id] || state.blogs.find(blog => blog.id === id),
  },
  actions: {
    fetchBlogs() { return this.fetch(); },
    fetchBlogDetail(id) { return this.fetch(id); },
    async fetch(id) {
      const user = useUserStore();
      const generation = user.generation;
      const requestId = ++this.requestId;
      const thumbRevision = this.thumbRevision;
      this.loading = true;
      this.error = '';
      try {
        const { data } = await (id ? blogApi.getDetail(id) : blogApi.getList());
        if (generation !== user.generation || requestId !== this.requestId) return;
        if (thumbRevision !== this.thumbRevision) return this.fetch(id);
        if (data.code !== 0) throw new Error(data.message);
        if (id) this.applyDetail(data.data);
        else {
          this.blogs = data.data;
          this.blogDetails = {};
        }
      } catch (error) {
        if (generation === user.generation && requestId === this.requestId) {
          this.error = error.response?.data?.message || '读取博客失败，请重试';
        }
      } finally {
        if (generation === user.generation && requestId === this.requestId) this.loading = false;
      }
    },
    applyDetail(blog) {
      this.blogDetails[blog.id] = blog;
      const listed = this.blogs.find(item => item.id === blog.id);
      if (listed) Object.assign(listed, blog);
    },
    updateBlogThumbStatus(id, hasThumb) {
      this.thumbRevision++;
      for (const blog of [this.blogDetails[id], this.blogs.find(item => item.id === id)]) {
        if (blog) blog.hasThumb = hasThumb;
      }
    },
  },
});
