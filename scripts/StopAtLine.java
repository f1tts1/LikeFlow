import com.sun.jdi.Bootstrap;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.request.EventRequest;

class StopAtLine {
    public static void main(String[] args) throws Exception {
        var connector = Bootstrap.virtualMachineManager().attachingConnectors().stream()
                .filter(candidate -> candidate.name().equals("com.sun.jdi.SocketAttach"))
                .findFirst().orElseThrow();
        var settings = connector.defaultArguments();
        settings.get("hostname").setValue("127.0.0.1");
        settings.get("port").setValue(args[0]);
        var target = connector.attach(settings);
        try {
            var type = target.classesByName(args[1]).getFirst();
            var location = type.locationsOfLine(Integer.parseInt(args[2])).getFirst();
            var breakpoint = target.eventRequestManager().createBreakpointRequest(location);
            breakpoint.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            breakpoint.enable();
            System.out.println("breakpoint armed");
            while (true) {
                var events = target.eventQueue().remove();
                if (events.stream().anyMatch(BreakpointEvent.class::isInstance)) {
                    System.out.println("breakpoint hit");
                    System.in.read();
                    events.resume();
                    return;
                }
                events.resume();
            }
        } catch (com.sun.jdi.VMDisconnectedException ignored) {
            // The fixture killed the target JVM while the event thread was suspended.
        } finally {
            try {
                target.dispose();
            } catch (com.sun.jdi.VMDisconnectedException ignored) {
                // The target is already gone.
            }
        }
    }
}
