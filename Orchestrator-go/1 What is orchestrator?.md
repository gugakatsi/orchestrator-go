* https://www.pluralsight.com/resources/blog/cloud/history-of-container-technology



* Unlike VMs, a container does not have a kernel. It does not have its own networking stack. It does not control resources like CPU, memory, and disk. In fact, the term container is just a **concept**; it is not a concrete technical reality like a VM.
*  The term container is really just shorthand for process and resource isolation in the Linux kernel. So when we talk about containers, what we really are talking about are namespaces and control groups (cgroups), both of which are features of the Linux kernel.

* Namespaces are a mechanism to isolate processes and their resources from each other. Cgroups provide limits and accounting for a collection of processes.


* https://www.youtube.com/watch?v=8fi7uSYlOdc


* The real benefit of containers is that they give the application the impression that it is the sole application running on the operating system and thus has access to all of the operating system’s resources.

