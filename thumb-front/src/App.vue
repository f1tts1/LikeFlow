<template>
  <div v-if="user.error && !user.ready" role="alert" class="container-custom py-8">
    {{ user.error }}
    <button class="btn btn-outline" @click="user.restoreLogin()">重新查询身份</button>
  </div>
  <router-view v-if="user.ready || route.name === 'Login'" />
</template>

<script setup>
import { onMounted } from 'vue';
import { useRoute } from 'vue-router';
import { useUserStore } from './stores/user';

const user = useUserStore();
const route = useRoute();
onMounted(() => user.restoreLogin());
</script>
