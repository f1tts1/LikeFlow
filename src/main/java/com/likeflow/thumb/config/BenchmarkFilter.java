package com.likeflow.thumb.config;

import com.zaxxer.hikari.HikariDataSource;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.management.ObjectName;
import java.io.IOException;
import java.lang.management.ManagementFactory;

/** Request and pool samples for the opt-in, isolated S5 comparison. */
@Component
@Profile("benchmark")
class BenchmarkFilter extends OncePerRequestFilter {
    private final HikariDataSource dataSource;

    BenchmarkFilter(HikariDataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        response.setHeader("X-Request-Virtual", Boolean.toString(Thread.currentThread().isVirtual()));
        if ("/api/ready".equals(request.getRequestURI())) {
            var db = dataSource.getHikariPoolMXBean();
            if (db != null) {
                response.setIntHeader("X-DB-Active", db.getActiveConnections());
                response.setIntHeader("X-DB-Waiting", db.getThreadsAwaitingConnection());
            }
            try {
                var server = ManagementFactory.getPlatformMBeanServer();
                for (var name : server.queryNames(new ObjectName("org.apache.commons.pool2:type=GenericObjectPool,*"), null)) {
                    response.addHeader("X-Redis-Pool", name.getKeyProperty("name") + "/"
                            + server.getAttribute(name, "NumActive") + "/" + server.getAttribute(name, "NumWaiters"));
                }
            } catch (javax.management.JMException error) {
                throw new ServletException("Could not sample Jedis pool", error);
            }
        }
        chain.doFilter(request, response);
    }
}
