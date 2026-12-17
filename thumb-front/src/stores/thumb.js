import { defineStore } from 'pinia';
import { blogApi, thumbApi } from '../api/services';
import { useUserStore } from './user';
import { useBlogStore } from './blog';

export const useThumbStore = defineStore('thumb', {
  state: () => ({ busy: {}, unknown: {}, message: {} }),
  actions: {
    doThumb(id) { return this.change(id, true); },
    undoThumb(id) { return this.change(id, false); },
    async change(id, liked) {
      const user = useUserStore();
      if (!user.isLoggedIn || this.busy[id] || this.unknown[id]) return;
      const generation = user.generation;
      this.busy[id] = true;
      this.message[id] = '';
      try {
        const { data } = await (liked ? thumbApi.doThumb(id) : thumbApi.undoThumb(id));
        if (generation !== user.generation) return;
        if (data.code !== 0 || data.data !== true) throw new Error(data.message);
        useBlogStore().updateBlogThumbStatus(id, liked);
        this.message[id] = '已受理，计数稍后更新';
      } catch (error) {
        if (generation !== user.generation) return;
        const code = error.response?.data?.code;
        if (code === 40100) {
          await user.restoreLogin();
        } else if ([40000, 40400, 42900, 50300].includes(code)) {
          this.message[id] = error.response.data.message;
        } else {
          this.unknown[id] = true;
          this.message[id] = code === 40900 ? '状态已变化，正在核实' : '结果未知，正在核实';
          await this.verify(id);
        }
      } finally {
        if (generation === user.generation) this.busy[id] = false;
      }
    },
    async verify(id) {
      const user = useUserStore();
      const generation = user.generation;
      try {
        const { data } = await blogApi.getDetail(id);
        if (generation !== user.generation) return;
        if (typeof data.data?.hasThumb !== 'boolean') {
          await user.restoreLogin();
          return;
        }
        useBlogStore().applyDetail(data.data);
        this.unknown[id] = false;
        this.message[id] = '已核实当前状态';
      } catch {
        if (generation === user.generation) this.message[id] = '暂时无法核实，请重试查询';
      }
    },
  },
});
