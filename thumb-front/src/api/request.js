import axios from 'axios';

const request = axios.create({ baseURL: '/api', timeout: 10000, withCredentials: true });

export const get = (url, params) => request.get(url, { params });
export const post = (url, data) => request.post(url, data);
