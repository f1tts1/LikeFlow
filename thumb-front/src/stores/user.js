import { defineStore } from 'pinia';
import { userApi } from '../api/services';
import { useBlogStore } from './blog';
import { useThumbStore } from './thumb';

export const useUserStore = defineStore('user', {
  state: () => ({ currentUser: null, generation: 0, busy: false, ready: false, error: '' }),
  getters: {
    isLoggedIn: state => state.ready && !!state.currentUser,
    getUserId: state => state.currentUser?.id,
    getUsername: state => state.currentUser?.username,
  },
  actions: {
    clearUser() {
      this.generation++;
      this.currentUser = null;
      this.ready = false;
      useBlogStore().$reset();
      useThumbStore().$reset();
      localStorage.removeItem('userId');
    },
    async changeIdentity(action) {
      if (this.busy) return false;
      this.busy = true;
      this.error = '';
      this.clearUser();
      try {
        const { data } = await action();
        if (data.code !== 0) throw new Error(data.message);
        this.currentUser = typeof data.data === 'object' ? data.data : null;
        this.ready = true;
        return true;
      } catch (error) {
        if (error.response?.data?.code === 40400) {
          try {
            const { data } = await userApi.getLoginUser();
            if (data.code === 0) {
              this.currentUser = data.data;
              this.ready = true;
            }
          } catch {
            // Keep identity unresolved until the next successful session query.
          }
        }
        this.error = error.response?.data?.message || '无法核实登录状态，请重试';
        return false;
      } finally {
        this.busy = false;
      }
    },
    login(id) { return this.changeIdentity(() => userApi.login(id)); },
    logout() { return this.changeIdentity(userApi.logout); },
    restoreLogin() { return this.changeIdentity(userApi.getLoginUser); },
  },
});
