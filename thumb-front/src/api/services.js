import { get, post } from './request';

export const blogApi = {
  getList: () => get('/blog/list'),
  getDetail: blogId => get('/blog/get', { blogId }),
};

export const userApi = {
  login: userId => get('/user/login', { userId }),
  logout: () => post('/user/logout'),
  getLoginUser: () => get('/user/get/login'),
};

export const thumbApi = {
  doThumb: blogId => post('/thumb/do', { blogId }),
  undoThumb: blogId => post('/thumb/undo', { blogId }),
};
