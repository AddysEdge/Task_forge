package com.taskforge.service;

import com.taskforge.model.JobStatus;
import com.taskforge.repository.JobRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.jpa.repository.Query;

import java.lang.reflect.Method;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lifecycle is written down twice: as SQL guards in {@link JobRepository}, which run, and as
 * a table in {@link JobStateMachine}, which people read. This test keeps them the same.
 */
class JobStateMachineSqlTest {

    private static final Pattern TARGET = Pattern.compile("SET\\s+status\\s*=\\s*'(\\w+)'");
    private static final Pattern GUARD = Pattern.compile("AND\\s+status\\s*(?:=\\s*('\\w+')|IN\\s*\\(([^)]*)\\))");
    private static final Pattern STATUS = Pattern.compile("'(\\w+)'");

    @Test
    @DisplayName("the SQL guards and the lifecycle table allow exactly the same transitions")
    void tableMatchesTheSqlGuards() {
        JobStateMachine stateMachine = new JobStateMachine();
        Map<JobStatus, Set<JobStatus>> table = new EnumMap<>(JobStatus.class);
        for (JobStatus status : JobStatus.values()) {
            table.put(status, stateMachine.allowedTransitionsFrom(status));
        }

        assertThat(transitionsInSql()).isEqualTo(table);
    }

    private static Map<JobStatus, Set<JobStatus>> transitionsInSql() {
        Map<JobStatus, Set<JobStatus>> transitions = new EnumMap<>(JobStatus.class);
        for (JobStatus status : JobStatus.values()) {
            transitions.put(status, EnumSet.noneOf(JobStatus.class));
        }

        for (Method method : JobRepository.class.getDeclaredMethods()) {
            Query query = method.getAnnotation(Query.class);
            if (query == null) {
                continue;
            }
            Matcher target = TARGET.matcher(query.value());
            if (!target.find()) {
                continue; // Reads, and updates such as renewLease that keep the status.
            }

            Matcher guard = GUARD.matcher(query.value());
            assertThat(guard.find())
                    .as("%s changes the status without checking the current one", method.getName())
                    .isTrue();

            Matcher from = STATUS.matcher(guard.group());
            while (from.find()) {
                transitions.get(JobStatus.valueOf(from.group(1))).add(JobStatus.valueOf(target.group(1)));
            }
        }
        return transitions;
    }
}
